/** Finite stage-one BTCUSDT latency benchmark. No orders, signal counts or venue credentials. */
import {appendFileSync, mkdirSync, mkdtempSync, writeFileSync} from 'node:fs';
import {join, resolve} from 'node:path';
import {parseArgs} from 'node:util';
import WebSocket from 'ws';
import {buildBinanceRequest, buildBinanceSubscription, normalizeBinanceAggTrade,
  normalizeBinanceDepth, normalizeBinanceDepthDelta} from '../src/adapters/binance.mts';
import {deadlineMs, decisionBody, isRecord, measureDecision, model, question, summarize,
  type Measurement} from '../src/server/scalping/latency-probe.mts';
import {ProbeBook} from '../src/server/scalping/probe-book.mts';

const {values} = parseArgs({options: {samples: {type:'string', default:'20'},
  'output-root': {type:'string', default:'Research_Results/decisions-latency'}}});
const target = Number(values.samples);
if (!Number.isSafeInteger(target) || target < 1 || target > 200) throw new Error('Use --samples 1..200');
const key = process.env.OPENAI_API_KEY;
if (!key || /\s/.test(key)) throw new Error('A server-side OPENAI_API_KEY is required');

const root = resolve(values['output-root']);
mkdirSync(root, {recursive:true});
const dir = mkdtempSync(join(root, 'probe-'));
const writeJson = (name: string, data: unknown) =>
  writeFileSync(join(dir, name), JSON.stringify(data, null, 2) + '\n', {mode:0o600});
const append = (name: string, data: unknown) =>
  appendFileSync(join(dir, name), JSON.stringify(data) + '\n', {mode:0o600});
const options = {symbol:'BTCUSDT', marketType:'perpetual', family:'usdm'} as const;
const book = new ProbeBook();
const started = new Date().toISOString();
const origin = performance.timeOrigin;
const results: Measurement[] = [];
const counts = {snapshot:0, depth:0, aggTrade:0, duplicateTrade:0, tradeGaps:0};
type Trade = ReturnType<typeof normalizeBinanceAggTrade>;
type Delta = ReturnType<typeof normalizeBinanceDepthDelta>;
const buffered: {value: Delta; at:number}[] = [];
const tape: Trade[] = [];
let lastTradeId = -1, lastProbe = -Infinity, syncAt: number | undefined;
let seedStarted = false, stopped = false, reason = '', pending: Promise<void> | undefined;
let finish!: () => void;
const finished = new Promise<void>(resolve => {finish = resolve;});
const sockets: WebSocket[] = [];
const cancel = new AbortController();
function stop(why: string) {
  if (stopped) return;
  stopped = true; reason = why;
  cancel.abort();
  for (const socket of sockets) socket.terminate();
  finish();
}
function applyDelta(value: Delta, at: number) {
  book.delta(value, at);
  if (book.synchronized && syncAt === undefined) syncAt = performance.now();
}
async function seed() {
  const url = buildBinanceRequest('depth', {...options, limit:1000}).url;
  const response = await fetch(url, {redirect:'error', signal:AbortSignal.any([cancel.signal, AbortSignal.timeout(8_000)])});
  if (!response.ok) throw new Error('snapshot_http_' + response.status);
  const data: unknown = await response.json();
  if (stopped) return;
  const at = performance.now(), wallMs = Date.now();
  append('market.jsonl', {kind:'snapshot', wallMs, monoMs:at, data});
  book.snapshot(normalizeBinanceDepth(data, {...options, receivedAt:wallMs}));
  counts.snapshot++;
  for (const frame of buffered) applyDelta(frame.value, frame.at);
  buffered.length = 0;
}

function tradeFrame(data: Record<string, unknown>, at: number, wallMs: number, credential: string) {
  const trade = normalizeBinanceAggTrade(data, {...options, receivedAt:wallMs});
  const id = Number(data.a);
  if (id <= lastTradeId) {counts.duplicateTrade++; return;}
  if (lastTradeId >= 0 && id !== lastTradeId + 1) {tape.length = 0; counts.tradeGaps++;}
  lastTradeId = id;
  tape.push(trade);
  if (tape.length > 8) tape.shift();
  if (tape.length !== 8 || syncAt === undefined || at - syncAt < 1000 ||
      pending || at - lastProbe < 1000 || results.length >= target) return;
  const index = results.length;
  const side = index % 2 === 0 ? 'ask' : 'bid';
  const context = book.evidence(side, at);
  if (!context || context.ageAtTriggerMs > 1_000) return;
  const strategy = index % 4 < 2 ? 'bounce' : 'breakout';
  const direction = (side === 'bid') === (strategy === 'bounce') ? 'long' : 'short';
  const body = decisionBody({instrument:'BTCUSDT', market:'Binance USD-M perpetual', benchmarkOnly:true,
    scenario:{strategy, direction, nominalUsdt:1000, targetPct:0.30, stopPct:0.15, maxSeconds:180},
    book:context, triggerTradeIds:tape.slice(-2).map(t => t.tradeId),
    recentTrades:tape.map(t => ({id:t.tradeId, time:t.sourceTimestamp, price:t.price, amount:t.amount, side:t.side}))});
  const preparedAt = performance.now();
  lastProbe = at;
  const probeId = index + 1;
  const trigger = {probeId, phase:'benchmark_only', triggerWallMs:wallMs, triggerMonoMs:at, preparedMonoMs:preparedAt};
  append('probes.jsonl', {...trigger, event:'request', body});
  pending = measureDecision(at, body, credential).then(result => {
    results.push(result);
    append('probes.jsonl', {...trigger, event:'result', ...result});
    if (results.length === target) stop('sample_complete');
    else if ([400,401,403,404,422].includes(result.httpStatus ?? 0) || result.errorCode === 'insufficient_quota' || result.httpStatus === 429)
      stop('api_' + (result.errorCode ?? result.httpStatus));
  }).catch(() => stop('measurement_record_failed')).finally(() => {pending = undefined;});
}

function openStream(channel: 'depth' | 'aggTrade', credential: string) {
  const socket = new WebSocket(buildBinanceSubscription(channel, options).url);
  sockets.push(socket);
  socket.on('error', () => stop(channel + '_socket_error'));
  socket.on('close', () => stop(channel + '_socket_closed'));
  socket.on('message', raw => {
    const at = performance.now(), wallMs = Date.now();
    if (stopped) return;
    try {
      if (!(raw instanceof Uint8Array)) throw new Error('invalid_wire_frame');
      const data: unknown = JSON.parse(Buffer.from(raw).toString('utf8'));
      if (!isRecord(data) || data.s !== options.symbol || (data.st != null && data.st !== 1) ||
        data.e !== (channel === 'depth' ? 'depthUpdate' : 'aggTrade')) return;
      counts[channel]++;
      append('market.jsonl', {kind:channel, wallMs, monoMs:at, data});
      if (channel === 'aggTrade') {tradeFrame(data, at, wallMs, credential); return;}
      const delta = normalizeBinanceDepthDelta(data, {...options, receivedAt:wallMs});
      if (book.sequence) {applyDelta(delta, at); return;}
      buffered.push({value:delta, at});
      if (buffered.length > 500) throw new Error('snapshot_buffer_full');
      if (!seedStarted) {
        seedStarted = true;
        void seed().catch(error => stop(error instanceof Error ? error.message : 'snapshot_failed'));
      }
    } catch (error) {
      stop(error instanceof Error ? error.message : 'market_frame_failed');
    }
  });
}

writeJson('session.json', {started, performanceTimeOrigin:origin, instrument:options, model, question,
  requestedSamples:target, deadlineMs, node:process.version, platform:process.platform, architecture:process.arch,
  trigger:'Second of the last two consecutive aggTrade messages in a live eight-trade window. Scenarios rotate for payload coverage; no strategy signals are counted.',
  spacing:'At most one outstanding request, at least 1000 ms between triggers. First HTTP connection included.',
  percentiles:'Nearest-rank of validated choices only. On-time fraction uses all attempted requests.'});
const timer = setTimeout(() => stop('session_timeout'), 30_000 + target * 12_000);
const interrupt = () => stop('interrupted');
process.once('SIGINT', interrupt);
process.once('SIGTERM', interrupt);
try {
  openStream('depth', key);
  openStream('aggTrade', key);
  await finished;
} finally {
  stop('session_finished');
  clearTimeout(timer);
  await pending;
  process.off('SIGINT', interrupt);
  process.off('SIGTERM', interrupt);
}
const summary = {started, ended:new Date().toISOString(), model, reason, requested:target,
  capture:counts, ...summarize(results)};
writeJson('summary.json', summary);
console.log(JSON.stringify({output:dir, ...summary}, null, 2));
if (reason !== 'sample_complete' || summary.validChoices === 0) process.exitCode = 1;
