/** Run the BTCUSDT detector or its paper execution engine on live or recorded Binance data. */
import { appendFileSync, createReadStream, existsSync, mkdirSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { basename, dirname, join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { parseArgs } from 'node:util';
import { captureSignals } from '../src/server/scalping/signal-stream.mts';
import { readRecord, SignalFeed, type MarketRecord } from '../src/server/scalping/signal-feed.mts';
import { signalConfig } from '../src/server/scalping/signal-detector.mts';
import { paperRules, type Stamp } from '../src/server/scalping/paper-broker.mts';
import { PaperSession } from '../src/server/scalping/paper-session.mts';

const {values} = parseArgs({options:{
  replay:{type:'string'}, seconds:{type:'string'}, 'output-root':{type:'string'},
  paper:{type:'boolean'}, 'fee-bps':{type:'string'}, 'funding-file':{type:'string'},
}});
if (values.replay !== undefined && !values.replay.trim()) throw new Error('--replay requires a path');
const seconds = Number(values.seconds);
if (values.seconds !== undefined && (values.replay || !Number.isSafeInteger(seconds) || seconds < 1 || seconds > 86400))
  throw new Error('--seconds accepts 1..86400 for a live capture only');
if (!values.paper && (values['fee-bps']!==undefined || values['funding-file']!==undefined))
  throw new Error('execution settings require --paper');
if (values['funding-file']!==undefined && (!values.replay || !values['funding-file'].trim()))
  throw new Error('--funding-file requires a replay and a path');
const feeBps = Number(values['fee-bps'] ?? paperRules.defaultTakerFeeBps);
if (values['fee-bps']!==undefined && (!values['fee-bps'].trim() || !Number.isFinite(feeBps) || feeBps<0 || feeBps>=10_000))
  throw new Error('invalid --fee-bps');
const root = resolve(values['output-root'] ?? (values.paper ? 'Research_Results/scalping-paper' : 'Research_Results/scalping-signals'));
mkdirSync(root,{recursive:true});
const dir = mkdtempSync(join(root, values.replay ? 'replay-' : 'live-'));
const feed = new SignalFeed();
const signalsPath = join(dir,'signals.jsonl');
const marketPath = join(dir,'market.jsonl');
writeFileSync(signalsPath,'',{mode:0o600});
const writeJson = (name:string, value:unknown) => writeFileSync(join(dir,name),JSON.stringify(value,null,2)+'\n',{mode:0o600});
const replayDir = values.replay && basename(values.replay)==='market.jsonl' ? dirname(resolve(values.replay)) : undefined;
function sidecar(name: string) {
  const path = replayDir && join(replayDir,name);
  return path && existsSync(path) ? path : undefined;
}
const fundingFile = values['funding-file'] ?? sidecar('funding.jsonl');
const storedSession = values.paper && sidecar('session.json');
const storedFee: unknown = storedSession && JSON.parse(readFileSync(storedSession,'utf8')).paper?.feeBps;
const appliedFee = values['fee-bps']===undefined && typeof storedFee==='number' ? storedFee : feeBps;
const paper = values.paper ? new PaperSession(dir,appliedFee,fundingFile) : undefined;
writeJson('session.json',{config:signalConfig,started:new Date().toISOString(),input:values.replay ?? 'live',timeOrigin:performance.timeOrigin,
  ...(paper && {paper:{...paperRules,feeBps:appliedFee,fundingSource:fundingFile ?? 'binance-public-history'}})});
let last: Stamp = {monoMs:0,wallMs:0};
function accept(record: MarketRecord) {
  last = {monoMs:record.monoMs,wallMs:record.wallMs};
  if (!values.replay) appendFileSync(marketPath,JSON.stringify(record)+'\n',{mode:0o600});
  const signals = paper ? paper.apply(feed,record) : feed.accept(record);
  for (const signal of signals) appendFileSync(signalsPath,JSON.stringify(signal)+'\n');
  return feed.needsRecovery;
}
let completed = false;
try {
  if (values.replay) {
    const file = createReadStream(values.replay);
    try {
      for await (const line of createInterface({input:file, crlfDelay:Infinity})) {
        if (line.trim()) accept(readRecord(JSON.parse(line)));
        if (paper && paper.buffered >= 256) await paper.flush();
      }
    } finally { file.destroy(); }
    const endPath = paper && sidecar('end.json');
    if (endPath) {
      const end = readRecord({kind:'reset',data:{},...JSON.parse(readFileSync(endPath,'utf8'))});
      if (end.monoMs < last.monoMs) throw new Error('capture_end_precedes_market');
      last = {monoMs:end.monoMs,wallMs:end.wallMs};
    }
  } else {
    const controller = new AbortController();
    const stop = () => controller.abort();
    const timer = values.seconds ? setTimeout(stop, seconds * 1000) : undefined;
    let wake: ReturnType<typeof setTimeout> | undefined, wakeAt: number | undefined;
    function schedule() {
      const next = paper?.broker.nextWake(feed.executionBook);
      if (next===wakeAt) return;
      clearTimeout(wake);
      wakeAt=next;
      if (next!==undefined) wake=setTimeout(()=>{
        wakeAt=undefined;
        try {
          paper!.broker.advance(performance.now(),feed.executionBook);
          schedule();
        } catch (error) { storageError=error; stop(); }
      },Math.max(1,Math.ceil(next-performance.now())));
    }
    let storageError: unknown;
    const flush = paper && setInterval(()=>{ void paper.flush(true).catch(e=>{storageError=e;stop();}); },15_000);
    process.once('SIGINT',stop);
    process.once('SIGTERM',stop);
    try {
      await captureSignals(controller.signal,record=>{
        const recover = accept(record);
        if (paper) schedule();
        return recover;
      });
      if (storageError) throw storageError;
    } finally {
      last = {monoMs:performance.now(),wallMs:Date.now()};
      clearTimeout(wake); clearInterval(flush); clearTimeout(timer);
      process.off('SIGINT',stop);
      process.off('SIGTERM',stop);
    }
  }
  completed = feed.stats.syncs > 0 && feed.stats.trades > 0;
} finally {
  if (paper) {
    writeJson('end.json',last);
    await paper.finish(last,feed);
  }
  const summary = {completed, configVersion:signalConfig.version, ...feed.stats,...(paper && {paper:paper.summary})};
  writeJson('summary.json',summary);
  console.log(JSON.stringify({directory:dir,...summary}));
}
if (!completed) process.exitCode = 1;
