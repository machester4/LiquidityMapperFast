import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {PairedStore} from '../src/server/scalping/paired-store.mts';
import {pairedConfig} from '../src/server/scalping/paired-session.mts';
import {pilotReport,pilotRules,apiCost} from '../src/server/scalping/pilot-report.mts';
import type {EligibleSignal} from '../src/server/scalping/signal-detector.mts';

function opportunity(i:number,strategy:'bounce'|'breakout'):EligibleSignal {
  const t={id:'BTCUSDT:'+i,price:10000,exchangeMs:i,receivedMs:i,monoMs:i};
  return {id:'s'+i,configVersion:'test',instrument:'BTCUSDT',strategy,direction:'long',side:'ask',lower:9990,
    upperExclusive:10000,visibleUsdtAtTouch:3000,medianUsdtAtTouch:1000,persistenceMsAtTouch:1000,touchBookSequence:i,
    triggerBookSequence:i,touch:t,confirmations:[t,t],triggerMonoMs:i,triggerWallMs:i};
}
const usage={returnedModel:'gpt-6-luna',usage:{input_tokens:1000,input_tokens_details:{cached_tokens:200,cache_write_tokens:100},output_tokens:10}};
test('pilot charges uncached, cache reads and cache writes separately; unknown cost stays unknown',()=>{
  assert.ok(Math.abs(apiCost(usage)!-0.0000845)<1e-12);
  assert.equal(apiCost({}),null);assert.equal(apiCost({...usage,returnedModel:'unknown'}),null);
  assert.equal(apiCost({...usage,usage:{input_tokens:100,input_tokens_details:{cached_tokens:80,cache_write_tokens:30}}}),null);
});
test('143 bounces and 99 breakouts survive restart, seal on 243, drain settlements, and exclude later events',t=>{
  const dir=mkdtempSync(join(tmpdir(),'pilot-cut-'));t.after(()=>rmSync(dir,{recursive:true,force:true}));
  const config={...pairedConfig(5),pilot:pilotRules};
  let store=new PairedStore(dir,config);
  try {
    const add=(s:EligibleSignal)=>store.transaction(()=>store.add(s,{}));
    for (let i=1;i<=242;i++) assert.ok(add(opportunity(i,i<=143?'bounce':'breakout')));
    assert.equal(add(opportunity(100,'bounce')),false);
    assert.equal(pilotReport(store.pairs()).phase,'collecting');
    store.close();store=new PairedStore(dir,config);
    assert.equal(store.pilotSealed(),false);
    assert.ok(add(opportunity(243,'breakout')));assert.ok(store.pilotSealed());
    assert.equal(add(opportunity(244,'bounce')),false);
    const pairs=store.pairs();assert.equal(pilotReport(pairs).phase,'settling');
    for (const [i,p] of pairs.entries()) {
      p.decision='skipped';p.bot={status:'omitted',netUsdt:0};
      p.response={...usage,outcome:'on_time',withinDeadline:true,elapsedMs:i+1};
      p.reference={status:'closed',netUsdt:2,feesUsdt:1,fundingUsdt:-.25,entry:{wallMs:i*1000,feeUsdt:.5},exit:{wallMs:i*1000+1500,feeUsdt:.5}};
    }
    const check=pilotReport(pairs);assert.equal(check.phase,'final');assert.equal(check.totals.eligible,243);
    assert.equal(check.cutoff?.id,'s243');assert.equal(check.strategies.bounce.reference.peak,2);
    assert.equal(check.strategies.bounce.reference.knownNetUsdt,286);assert.equal(check.strategies.breakout.reference.feesUsdt,100);
    assert.equal(check.strategies.bounce.reference.knownFundingUsdt,-35.75);assert.equal(check.strategies.bounce.bot.omitted,143);
    assert.equal(check.totals.p50,122);assert.equal(check.totals.p95,231);
    assert.ok(Math.abs(check.totals.afterApiPerEligible!-(-2.0000845))<1e-10);
    pairs[0].reference.status='closed';pairs[0].reference.netUsdt=null;assert.equal(pilotReport(pairs).phase,'settling');
    pairs[0].reference.status='incomplete';pairs[0].response=null;
    const partial=pilotReport(pairs);assert.equal(partial.phase,'final');assert.equal(partial.strategies.bounce.reference.perEligible,null);
    assert.equal(partial.strategies.bounce.matched,142);assert.equal(partial.totals.unknownCosts,1);
    assert.equal(partial.totals.afterApiPerEligible,null);assert.equal(pilotReport(pairs,1).phase,'settling');
    // Two zones confirmed by the exact closing market message belong to the same instant.
    const sibling={...opportunity(243,'bounce'),id:'sibling'};assert.ok(add(sibling));
    assert.equal(pilotReport(store.pairs()).totals.eligible,244);
  } finally {store.close();}
});
