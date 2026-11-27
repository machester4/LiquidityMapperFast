/** Headless paired paper run. Each live session directory is resumable; replays are offline. */
import {appendFileSync,createReadStream,existsSync,mkdirSync,mkdtempSync,readFileSync,renameSync,writeFileSync} from 'node:fs';
import {dirname,join,resolve} from 'node:path';
import {createInterface} from 'node:readline';
import {parseArgs} from 'node:util';
import {captureSignals} from '../src/server/scalping/signal-stream.mts';
import {readRecord} from '../src/server/scalping/signal-feed.mts';
import {paperRules,type Stamp} from '../src/server/scalping/paper-broker.mts';
import {readFunding,type FundingHistory} from '../src/server/scalping/paper-funding.mts';
import {measureDecision,isRecord,deadlineMs,type Measurement} from '../src/server/scalping/latency-probe.mts';
import {PairedStore} from '../src/server/scalping/paired-store.mts';
import {pairedConfig,PairedSession,type Opportunity} from '../src/server/scalping/paired-session.mts';

import {pilotReport,pilotRules} from '../src/server/scalping/pilot-report.mts';

const {values}=parseArgs({options:{pilot:{type:'boolean'},session:{type:'string'},replay:{type:'string'},replies:{type:'string'},
  'funding-file':{type:'string'},'fee-bps':{type:'string'},seconds:{type:'string'}}});
const seconds=Number(values.seconds);
if (values.seconds!==undefined && (values.replay || !Number.isInteger(seconds) || seconds<1 || seconds>86400))
  throw new Error('use --seconds 1..86400 for a live capture');
if (!values.replay && (values.replies || values['funding-file'])) throw new Error('use recorded evidence with --replay');
const replay=values.replay && resolve(values.replay);
const sibling=(name:string)=>replay ? join(dirname(replay),name) : undefined;
const replayMeta=sibling('capture.json');
const meta=replayMeta && existsSync(replayMeta) ? JSON.parse(readFileSync(replayMeta,'utf8')) : undefined;
const fee=Number(values['fee-bps'] ?? meta?.feeBps ?? paperRules.defaultTakerFeeBps);
if (!Number.isFinite(fee) || fee<0 || fee>=10000 || values['fee-bps']==='') throw new Error('invalid taker fee');
if (!replay && !process.env.OPENAI_API_KEY && existsSync('.env.local')) process.loadEnvFile('.env.local');
const key=process.env.OPENAI_API_KEY;
if (!replay && (!key || /\s/.test(key))) throw new Error('live Decisions requires the dedicated OPENAI_API_KEY');
const base=resolve(values.pilot ? 'Research_Results/scalping-pilot' : 'Research_Results/scalping-paired');
mkdirSync(base,{recursive:true});
const dir=values.session ? resolve(values.session) : replay ? mkdtempSync(join(base,'replay-')) : join(base,'live');
if (replay && existsSync(join(dir,'paired.sqlite'))) throw new Error('replay requires a new session directory');
const clock=():Stamp=>({monoMs:performance.now(),wallMs:Date.now()});
const lines=(path:string)=>readFileSync(path,'utf8').split(/\r?\n/).filter(s=>s.trim()).map(s=>JSON.parse(s) as unknown);
const write=(path:string,value:unknown)=>writeFileSync(path,JSON.stringify(value,null,2)+'\n',{mode:0o600});
const append=(path:string,value:unknown)=>appendFileSync(path,JSON.stringify(value)+'\n',{mode:0o600});
const config={...pairedConfig(fee,meta?.config?.deadlineMs ?? deadlineMs),...(values.pilot && {pilot:pilotRules})};
const store=new PairedStore(dir,{...config,source:replay?'replay':'live'});
const session=new PairedSession(store,fee,clock());
let lastMarketWallMs:number|null=null;
function exportPairs(inflight=0,running=false) {
  const pairs=store.pairs();
  const decisions:Record<string,number>={};
  for (const p of pairs) decisions[p.decision]=(decisions[p.decision] ?? 0)+1;
  const summary={signals:pairs.length,bounce:pairs.filter(p=>p.signal.strategy==='bounce').length,
    breakout:pairs.filter(p=>p.signal.strategy==='breakout').length,decisions};
  writeFileSync(join(dir,'pairs.tmp'),pairs.map(p=>JSON.stringify(p)+'\n').join(''),{mode:0o600});
  renameSync(join(dir,'pairs.tmp'),join(dir,'pairs.jsonl'));
  write(join(dir,'summary.tmp'),summary); renameSync(join(dir,'summary.tmp'),join(dir,'summary.json'));
  if (values.pilot) {
    const report=pilotReport(pairs,inflight);
    write(join(dir,'pilot.tmp'),{...report,source:replay?'replay':'live',updatedAt:Date.now(),running,
      lastMarketWallMs,market:session.feed.stats,feeBps:fee,deadlineMs:config.deadlineMs});
    renameSync(join(dir,'pilot.tmp'),join(dir,'pilot.json'));
    return {...summary,phase:report.phase};
  }
  return {...summary,phase:undefined};
}
type Reply={signalId:string;measurement:Measurement;afterFrame?:number;received?:Stamp};
function readReply(row:unknown):Reply {
  if (!isRecord(row) || typeof row.signalId!=='string' || !row.signalId || !isRecord(row.measurement))
    throw new Error('invalid recorded reply');
  const m=row.measurement;
  if (!['on_time','late','refusal','http_error','invalid_response','network_error'].includes(String(m.outcome)) ||
      typeof m.elapsedMs!=='number' || !Number.isFinite(m.elapsedMs) || m.elapsedMs<0 ||
      ((m.outcome==='late' || m.outcome==='on_time') && m.choice!=='entrar' && m.choice!=='pasar') ||
      (row.afterFrame!==undefined && (typeof row.afterFrame!=='number' || !Number.isSafeInteger(row.afterFrame) || row.afterFrame<0)))
    throw new Error('invalid recorded measurement');
  let received:Stamp|undefined;
  if (row.received!==undefined) {
    const stamp=readRecord({kind:'reset',data:null,...(isRecord(row.received) ? row.received : {})});
    received={monoMs:stamp.monoMs,wallMs:stamp.wallMs};
  }
  return {signalId:row.signalId,received,measurement:m as unknown as Measurement,afterFrame:row.afterFrame};
}
async function playback(path:string) {
  const repliesPath=values.replies ?? sibling('replies.jsonl')!;
  const replies=new Map<string,Reply>();
  for (const row of lines(repliesPath)) {
    const r=readReply(row);
    if (replies.has(r.signalId)) throw new Error('duplicate reply in recording');
    replies.set(r.signalId,r);
  }
  const fundingPath=values['funding-file'] ?? sibling('funding.jsonl')!;
  const history:FundingHistory[]=existsSync(fundingPath) ? lines(fundingPath).map(readFunding) : [];
  if (values['funding-file'] && !existsSync(fundingPath)) throw new Error('missing funding file');
  let last:Stamp={monoMs:0,wallMs:0}, frame=0;
  const waiting:{r:Reply;due:Stamp}[]=[];
  function drain(until:number,priorFrames:number) {
    while (waiting.length && waiting[0].due.monoMs<=until) {
      const {r,due}=waiting[0];
      if (r.afterFrame!==undefined && r.afterFrame>priorFrames) break;
      waiting.shift();
      session.reply(r.signalId,r.measurement,due);
    }
  }
  for await (const line of createInterface({input:createReadStream(path),crlfDelay:Infinity})) {
    if (!line.trim()) continue;
    const row=readRecord(JSON.parse(line));
    drain(row.monoMs,frame);
    frame++;
    lastMarketWallMs=row.wallMs;
    last={monoMs:row.monoMs,wallMs:row.wallMs};
    for (const {signal} of session.market(row)) {
      const r=replies.get(signal.id);
      if (!r) continue; // a lost response remains pending until its own deadline
      replies.delete(signal.id);
      waiting.push({r,due:r.received ?? {monoMs:signal.triggerMonoMs+r.measurement.elapsedMs,
        wallMs:signal.triggerWallMs+Math.round(r.measurement.elapsedMs)}});
    }
    waiting.sort((a,b)=>a.due.monoMs-b.due.monoMs);
  }
  if (replies.size && !(values.pilot && store.pilotSealed())) throw new Error('reply without matching signal in replay');
  const endPath=sibling('end.json')!;
  if (existsSync(endPath)) {
    const end=readRecord({...JSON.parse(readFileSync(endPath,'utf8')),kind:'reset',data:{}});
    if (end.monoMs<last.monoMs) throw new Error('invalid capture end');
    last={monoMs:end.monoMs,wallMs:end.wallMs};
  }
  drain(last.monoMs,frame);
  session.stop(last);
  drain(Infinity,frame);
  if (waiting.length) throw new Error('reply after nonexistent market frame');
  session.tick({monoMs:last.monoMs+config.deadlineMs+1,wallMs:last.wallMs+config.deadlineMs+1});
  await session.fund(history);
  return {directory:dir,market:session.feed.stats,...exportPairs()};
}

async function live() {
  const published=join(dir,'pilot.json');
  if (values.pilot && store.pilotSealed() && existsSync(published)) {
    const previous=JSON.parse(readFileSync(published,'utf8'));
    if (previous.phase==='final' && pilotReport(store.pairs()).phase==='final')
      return {directory:dir,phase:'final',signals:previous.totals.eligible};
  }
  const capture=mkdtempSync(join(dir,'capture-'));
  write(join(capture,'capture.json'),{feeBps:fee,config,processTimeOrigin:performance.timeOrigin});
  for (const name of (values.pilot?['replies','funding']:['market','replies','funding'])) writeFileSync(join(capture,name+'.jsonl'),'',{mode:0o600});
  const stopController=new AbortController();
  const stop=()=>stopController.abort();
  const timer=values.seconds ? setTimeout(stop,seconds*1000) : undefined;
  let frame=0, stopped=false, fatal:unknown, wake:ReturnType<typeof setTimeout>|undefined,scheduled=Infinity;
  let funds:Promise<void>|undefined;
  const jobs=new Set<Promise<void>>();
  function fail(e:unknown) { fatal=e; stop(); }
  function schedule() {
    const now=clock(),next=session.wake(now);
    if (next===scheduled) return;
    clearTimeout(wake); scheduled=next;
    if (next!==Infinity) wake=setTimeout(()=>{
      scheduled=Infinity;
      try { session.tick(clock()); schedule(); } catch (e) { fail(e); }
    },Math.max(1,Math.ceil(next-now.monoMs)));
  }
  function send({signal,body}:Opportunity) {
    const work=measureDecision(signal.triggerMonoMs,body,key!).then(m=>{
      const at={monoMs:signal.triggerMonoMs+m.elapsedMs,wallMs:Date.now()};
      session.reply(signal.id,m,at);
      append(join(capture,'replies.jsonl'),{signalId:signal.id,measurement:m,received:at,afterFrame:frame});
      if (!stopped) schedule();
    }).catch(fail).finally(()=>jobs.delete(work));
    jobs.add(work);
  }
  function publish() {
    const result=exportPairs(jobs.size,true);
    if (values.pilot && result.phase==='final') stop();
  }
  const flush=setInterval(()=>{
    // Leave live settlements pending during the venue's publication window.
    if (Date.now()%3_600_000 < 60_000) { try { publish(); } catch (e) { fail(e); } return; }
    if (!funds) funds=session.fund().then(publish).catch(fail).finally(()=>{funds=undefined;});
  },values.pilot?5000:15_000);
  process.once('SIGINT',stop); process.once('SIGTERM',stop);
  try {
    if (values.pilot) publish();
    schedule();
    await captureSignals(stopController.signal,row=>{
      frame++;
      lastMarketWallMs=row.wallMs;
      if (!values.pilot) append(join(capture,'market.jsonl'),row);
      for (const op of session.market(row)) send(op);
      schedule();
      return session.feed.needsRecovery;
    });
  } finally {
    stopped=true; clearInterval(flush); clearTimeout(timer); clearTimeout(wake);
    const end=clock(); write(join(capture,'end.json'),end);
    session.stop(end);
    await Promise.all(jobs); await funds;
    session.tick(clock());
    await session.fund();
    const history=store.captureFunding();
    for (const h of history) append(join(capture,'funding.jsonl'),h);
    process.off('SIGINT',stop); process.off('SIGTERM',stop);
  }
  const summary=exportPairs();
  if (fatal) throw fatal;
  if (summary.phase!=='final' && (!session.feed.stats.syncs || !session.feed.stats.trades)) process.exitCode=1;
  return {directory:dir,capture,market:session.feed.stats,...summary};
}
// Also expose progress during a replay that is still receiving recorded frames.
const preview=values.pilot && replay ? setInterval(()=>exportPairs(),2000) : undefined;
try {
  if (preview) exportPairs();
  console.log(JSON.stringify(replay ? await playback(replay) : await live()));
} finally { clearInterval(preview); store.close(); }
