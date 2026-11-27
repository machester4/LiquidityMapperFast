/** Run headless on the live BTCUSDT feed, or replay a stage-one/two event journal in recorded order. */
import { appendFileSync, createReadStream, mkdirSync, mkdtempSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { parseArgs } from 'node:util';
import { captureSignals } from '../src/server/scalping/signal-stream.mts';
import { readRecord, SignalFeed, type MarketRecord } from '../src/server/scalping/signal-feed.mts';
import { signalConfig } from '../src/server/scalping/signal-detector.mts';

const {values} = parseArgs({options:{
  replay:{type:'string'}, seconds:{type:'string'}, 'output-root':{type:'string', default:'Research_Results/scalping-signals'},
}});
if (values.replay !== undefined && !values.replay.trim()) throw new Error('--replay requires a path');
const seconds = Number(values.seconds);
if (values.seconds !== undefined && (values.replay || !Number.isSafeInteger(seconds) || seconds < 1 || seconds > 86400))
  throw new Error('--seconds accepts 1..86400 for a live capture only');
const root = resolve(values['output-root']);
mkdirSync(root,{recursive:true});
const dir = mkdtempSync(join(root, values.replay ? 'replay-' : 'live-'));
const feed = new SignalFeed();
const signalsPath = join(dir,'signals.jsonl');
const marketPath = join(dir,'market.jsonl');
writeFileSync(signalsPath,'',{mode:0o600});
const writeJson = (name:string, value:unknown) => writeFileSync(join(dir,name),JSON.stringify(value,null,2)+'\n',{mode:0o600});
const started = new Date().toISOString();
writeJson('session.json',{config:signalConfig, started, input:values.replay ?? 'live', timeOrigin:performance.timeOrigin});
function accept(record: MarketRecord) {
  if (!values.replay) appendFileSync(marketPath,JSON.stringify(record)+'\n',{mode:0o600});
  for (const signal of feed.accept(record)) appendFileSync(signalsPath,JSON.stringify(signal)+'\n');
  return feed.needsRecovery;
}
let completed = false;
try {
  if (values.replay) {
    const file = createReadStream(values.replay);
    try {
      for await (const line of createInterface({input:file, crlfDelay:Infinity})) {
        if (line.trim()) accept(readRecord(JSON.parse(line)));
      }
    } finally { file.destroy(); }
  } else {
    const controller = new AbortController();
    const stop = () => controller.abort();
    const timer = values.seconds ? setTimeout(stop, seconds * 1000) : undefined;
    process.once('SIGINT',stop);
    process.once('SIGTERM',stop);
    try { await captureSignals(controller.signal,accept); }
    finally {
      clearTimeout(timer);
      process.off('SIGINT',stop);
      process.off('SIGTERM',stop);
    }
  }
  completed = feed.stats.syncs > 0 && feed.stats.trades > 0;
} finally {
  const summary = {completed, configVersion:signalConfig.version, ...feed.stats};
  writeJson('summary.json',summary);
  console.log(JSON.stringify({directory:dir,...summary}));
}
if (!completed) process.exitCode = 1;
