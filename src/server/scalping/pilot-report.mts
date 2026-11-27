import {isRecord,model} from './latency-probe.mts';
import type {DecisionState,PairedStore} from './paired-store.mts';

// Standard global Decisions pricing per million tokens, verified 2026-11-27.
export const pilotRules={version:'btc-pilot-v1',minimumPerStrategy:100,usdPerMillion:{
  input:0.10,cached:0.01,write:0.125,output:0,longContextThreshold:272000,longContextMultiplier:2},
  pricing:'https://developers.openai.com/api/docs/guides/decisions#pricing-and-availability'} as const;
type Pair=ReturnType<PairedStore['pairs']>[number];
type Leg={status:string;netUsdt?:number|null;feesUsdt?:number;fundingUsdt?:number;reason?:string;
  entry?:{wallMs:number;feeUsdt:number};exit?:{wallMs:number;feeUsdt:number};at?:{wallMs:number}};
const finite=(x:unknown):x is number=>typeof x==='number' && Number.isFinite(x);
const tokenCount=(v:unknown):v is number=>finite(v) && Number.isSafeInteger(v) && v>=0;

export function apiCost(response:unknown):number|null {
  if (!isRecord(response) || response.returnedModel!==model || !isRecord(response.usage)) return null;
  const usage=response.usage, details=usage.input_tokens_details;
  if (!tokenCount(usage.input_tokens) || !isRecord(details)) return null;
  const cached=details.cached_tokens, writes=details.cache_write_tokens;
  if (!tokenCount(cached) || !tokenCount(writes) || cached+writes>usage.input_tokens) return null;
  const r=pilotRules.usdPerMillion;
  const cost=(usage.input_tokens-cached-writes)*r.input+cached*r.cached+writes*r.write;
  return cost*(usage.input_tokens>r.longContextThreshold?r.longContextMultiplier:1)/1e6;
}
function armStats(legs:(Leg|null)[]) {
  let closed=0,omitted=0,incomplete=0,pending=0,open=0,peak=0,net=0,fees=0,funding=0;
  const intervals:{time:number;change:number}[]=[];
  for (const leg of legs) {
    if (leg?.status==='omitted') omitted++;
    else if (leg?.status==='closed' && finite(leg.netUsdt)) { closed++;net+=leg.netUsdt; }
    else if (leg?.status==='incomplete') incomplete++;
    else pending++;
    if (!leg) continue;
    fees+=leg.feesUsdt ?? ((leg.entry?.feeUsdt ?? 0)+(leg.exit?.feeUsdt ?? 0));
    funding+=leg.fundingUsdt ?? 0;
    if (leg.entry) {
      const end=leg.exit?.wallMs ?? leg.at?.wallMs;
      if (leg.status==='opened') open++;
      if (end===undefined || end>leg.entry.wallMs) {
        intervals.push({time:leg.entry.wallMs,change:1});
        if (end!==undefined) intervals.push({time:end,change:-1});
      } else intervals.push({time:leg.entry.wallMs,change:0});
    }
  }
  let concurrent=0;
  for (const event of intervals.sort((a,b)=>a.time-b.time || a.change-b.change)) {
    concurrent+=event.change;peak=Math.max(peak,concurrent+(event.change===0?1:0));
  }
  const perEligible=legs.length && !pending && !incomplete ? net/legs.length : null;
  return {closed,omitted,incomplete,pending,open,peak,knownNetUsdt:net,feesUsdt:fees,knownFundingUsdt:funding,perEligible};
}
function strategyStats(pairs:Pair[]) {
  const reference=armStats(pairs.map(p=>p.reference)),bot=armStats(pairs.map(p=>p.bot));
  const decisions:Record<DecisionState,number>={pending:0,approved:0,skipped:0,refused:0,error:0,late:0,expired:0};
  const latencies:number[]=[];
  let timelyChoices=0,timelyReplies=0,knownCostUsd=0,unknownCosts=0,matched=0,matchedDelta=0;
  for (const p of pairs) {
    decisions[p.decision]++;
    const m=p.response;
    if (m?.withinDeadline && m.outcome!=='network_error') timelyReplies++;
    if (m?.outcome==='on_time' || m?.outcome==='late') {
      if (finite(m.elapsedMs)) latencies.push(m.elapsedMs);
      if (m.withinDeadline) timelyChoices++;
    }
    const cost=apiCost(m);
    if (cost===null) unknownCosts++; else knownCostUsd+=cost;
    if (finite(p.bot?.netUsdt) && finite(p.reference?.netUsdt)) { matched++;matchedDelta+=p.bot.netUsdt-p.reference.netUsdt; }
  }
  latencies.sort((a,b)=>a-b);
  const percentile=(q:number)=>latencies.length?latencies[Math.ceil(q*latencies.length)-1]:null;
  const delta=bot.perEligible===null || reference.perEligible===null ? null : bot.perEligible-reference.perEligible;
  return {eligible:pairs.length,reference,bot,decisions,timelyChoices,timelyReplies,p50:percentile(.5),p95:percentile(.95),
    knownCostUsd,unknownCosts,matched,matchedDelta,deltaPerEligible:delta,
    afterApiPerEligible:delta===null || unknownCosts ? null : delta-knownCostUsd/pairs.length};
}
export function pilotReport(pairs:Pair[],inflight=0) {
  let bounce=0,breakout=0,end=pairs.length,cutoff:Pair['signal']|null=null;
  for (let i=0;i<pairs.length;i++) {
    const s=pairs[i].signal;
    if (cutoff && (s.triggerWallMs!==cutoff.triggerWallMs || s.confirmations[1].id!==cutoff.confirmations[1].id)) {end=i;break;}
    if (s.strategy==='bounce') bounce++; else breakout++;
    if (!cutoff && bounce>=pilotRules.minimumPerStrategy && breakout>=pilotRules.minimumPerStrategy) cutoff=s;
  }
  const sample=pairs.slice(0,end);
  const strategies={bounce:strategyStats(sample.filter(p=>p.signal.strategy==='bounce')),
    breakout:strategyStats(sample.filter(p=>p.signal.strategy==='breakout'))};
  const totals=strategyStats(sample);
  const phase=!cutoff?'collecting':totals.reference.pending || totals.bot.pending || totals.decisions.pending || inflight?'settling':'final';
  const ledger=sample.map(p=>({id:p.signal.id,time:p.signal.triggerWallMs,strategy:p.signal.strategy,direction:p.signal.direction,
    decision:p.decision,latencyMs:p.response?.elapsedMs ?? null,costUsd:apiCost(p.response),
    reference:{status:p.reference?.status ?? 'pending',net:p.reference?.netUsdt ?? null,reason:p.reference?.reason ?? null},
    bot:{status:p.bot?.status ?? 'pending',net:p.bot?.netUsdt ?? null,reason:p.bot?.reason ?? null}}));
  return {rules:pilotRules,phase,cutoff:cutoff?{id:cutoff.id,wallMs:cutoff.triggerWallMs}:null,strategies,totals,ledger};
}
export type PilotReport=ReturnType<typeof pilotReport>;
