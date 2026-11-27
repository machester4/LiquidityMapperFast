import assert from 'node:assert/strict';
import test from 'node:test';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {PairedStore} from '../src/server/scalping/paired-store.mts';
import {pairedConfig,PairedSession} from '../src/server/scalping/paired-session.mts';
import type {MarketRecord} from '../src/server/scalping/signal-feed.mts';
import type {Measurement} from '../src/server/scalping/latency-probe.mts';

const origin=1_795_795_200_000;
const at=(ms:number)=>({monoMs:ms,wallMs:origin+Math.round(ms)});
const row=(kind:MarketRecord['kind'],ms:number,data:unknown):MarketRecord=>({...at(ms),kind,data});
const depth=(ms:number,seq:number,b:number[][]=[],a:number[][]=[])=>row('depth',ms,{e:'depthUpdate',s:'BTCUSDT',E:origin+ms,U:seq,u:seq,pu:seq-1,b,a});
const trade=(ms:number,id:number,p:number)=>row('aggTrade',ms,{e:'aggTrade',s:'BTCUSDT',a:id,p,q:0.01,T:origin+ms,m:true});

function frames() {
  const bids:number[][]=[], asks:number[][]=[];
  for (let i=0;i<35;i++) {
    const b=9999.4-i*10,a=9999.5+i*10;
    bids.push([b,1000/b]); asks.push([a,(i===0?4000:1000)/a]);
  }
  return [row('snapshot',0,{lastUpdateId:100,bids,asks}),depth(0,101),depth(500,102),trade(1000,1,9999.5),
    depth(1010,103,[[9999.8,1]],[[9999.5,0],[9999.9,.05],[10000.1,1]]),
    trade(1030,2,10000.1),trade(1050,3,10000.1)];
}
const moved=depth(1110,104,[[10001.8,2]],[[9999.9,0],[10000.1,0],[10002,1]]);
const targetAt=(ms:number,sequence:number)=>depth(ms,sequence,[[10048,2]],[[10002,0],...Array.from({length:4},(_,i)=>[10009.5+i*10,0]),[10060,1]]);
const target=targetAt(1620,105);
const funding=[{fromMs:origin,throughMs:origin+10_000,status:'verified' as const,payments:[]}];
const scenarios:[string,Measurement,number][]=[
  ['approved',{outcome:'on_time',choice:'entrar',elapsedMs:100},100],
  ['approved',{outcome:'on_time',choice:'entrar',elapsedMs:1_134},1_134],
  ['approved',{outcome:'on_time',choice:'entrar',elapsedMs:3_000},3_000],
  ['skipped',{outcome:'on_time',choice:'pasar',elapsedMs:100},100],
  ['refused',{outcome:'refusal',elapsedMs:100},100],
  ['error',{outcome:'http_error',httpStatus:429,elapsedMs:100},100],
  ['error',{outcome:'network_error',elapsedMs:100},100],
  ['error',{outcome:'invalid_response',elapsedMs:100},100],
  ['late',{outcome:'late',choice:'entrar',elapsedMs:3_001},3_001]
];
for (const [expected,m,elapsed] of scenarios) {
  test('paired '+expected+' '+m.outcome+' at '+elapsed+'ms',async t=>{
    const dir=mkdtempSync(join(tmpdir(),'paired-'));
    const db=new PairedStore(dir,pairedConfig(5));
    t.after(()=>{db.close();rmSync(dir,{recursive:true,force:true});});
    const run=new PairedSession(db,5,at(0));
    const ops=frames().flatMap(r=>run.market(r));
    assert.equal(ops.length,1);
    const [{signal,body}]=ops;
    const initial=db.pairs()[0];
    assert.equal(initial.decision,'pending'); assert.equal(initial.reference.entry.average,10000);
    assert.equal(initial.bot,null); assert.deepEqual(initial.request,body);
    run.market(moved);
    const refresh=[depth(1900,105),depth(2700,106),depth(3500,107)];
    for (const row of refresh.filter(r=>r.monoMs<=1050+elapsed)) run.market(row);
    if (expected==='late') {
      run.tick(at(4050));assert.equal(db.pairs()[0].decision,'pending');
      run.tick(at(4050.2));assert.equal(db.pairs()[0].decision,'expired');
    }
    run.reply(signal.id,m,at(1050+elapsed));
    run.reply(signal.id,{outcome:'on_time',choice:'entrar',elapsedMs:1},at(1050+elapsed));
    for (const row of refresh.filter(r=>r.monoMs>1050+elapsed)) run.market(row);
    run.market(targetAt(4200,108)); await run.fund(funding);
    const [pair]=db.pairs();
    assert.equal(pair.decision,expected);
    assert.equal(pair.reference.status,'closed'); assert.equal(pair.reference.entry.average,10000);
    assert.equal(pair.reference.entry.monoMs,1050); assert.equal(pair.reference.exit.average,10048);
    assert.equal(pair.response.outcome,m.outcome); assert.equal(pair.response.elapsedMs,elapsed);
    assert.deepEqual(pair.request,initial.request);
    if (expected==='approved') {
      assert.equal(pair.bot.status,'closed');assert.equal(pair.bot.signalId,pair.reference.signalId);
      assert.equal(pair.bot.entry.average,10002);assert.equal(pair.bot.entry.monoMs,1050+elapsed);
      assert.ok(pair.bot.netUsdt<pair.reference.netUsdt);
    } else {assert.equal(pair.bot.status,'omitted');assert.equal(pair.bot.netUsdt,0);}
  });
}
for (const originalDeadline of [500,3000]) test('restart honors a saved '+originalDeadline+' ms deadline and rejects duplicate work',t=>{
  const dir=mkdtempSync(join(tmpdir(),'paired-restart-'));
  t.after(()=>rmSync(dir,{recursive:true,force:true}));
  let db=new PairedStore(dir,pairedConfig(5,originalDeadline));
  let run=new PairedSession(db,5,at(0));
  const [{signal}]=frames().flatMap(r=>run.market(r));
  assert.equal(db.pairs()[0].reference.status,'opened');
  assert.throws(()=>new PairedStore(dir,pairedConfig(5)),/already_running/);
  db.close(); // Do not finish the paper position or account for a reply.
  assert.throws(()=>new PairedStore(dir,pairedConfig(6)),/configuration_changed/);
  db=new PairedStore(dir,pairedConfig(5));
  try {
    run=new PairedSession(db,5,{monoMs:10,wallMs:origin+1150});
    let p=db.pairs()[0];assert.equal(p.reference.reason,'process_restart');assert.equal(p.reference.netUsdt,null);
    assert.equal(p.reference.entry.average,10000);assert.equal(p.reference.exit,undefined);
    assert.equal(p.decision,'pending');assert.equal(p.recovered,true);
    run.reply(signal.id,{outcome:'on_time',choice:'entrar',elapsedMs:200},{monoMs:110,wallMs:origin+1250});
    run.tick({monoMs:originalDeadline-90,wallMs:signal.triggerWallMs+originalDeadline});assert.equal(db.pairs()[0].decision,'pending');
    run.tick({monoMs:originalDeadline-89,wallMs:signal.triggerWallMs+originalDeadline+1});p=db.pairs()[0];assert.equal(p.decision,'expired');assert.equal(p.bot.netUsdt,0);
    assert.equal(frames().flatMap(r=>run.market(r)).length,0);assert.equal(db.pairs().length,1);
    assert.deepEqual(db.pairs()[0],p);
  } finally { db.close(); }
});
test('an approval after a book interruption is an incomplete execution; it cannot fill from a later snapshot',t=>{
  const dir=mkdtempSync(join(tmpdir(),'paired-gap-')),db=new PairedStore(dir,pairedConfig(5));
  t.after(()=>{db.close();rmSync(dir,{recursive:true,force:true});});
  const run=new PairedSession(db,5,at(0));
  const [{signal}]=frames().flatMap(r=>run.market(r));
  run.market(row('reset',1060,{})); const [snapshot,bridge]=frames();
  run.market({...snapshot,...at(1070)}); run.market({...bridge,...at(1080)});
  run.reply(signal.id,{outcome:'on_time',choice:'entrar',elapsedMs:100},at(1150));
  const [p]=db.pairs();assert.equal(p.decision,'approved');assert.equal(p.bot.status,'incomplete');assert.equal(p.bot.netUsdt,null);
});
test('a committed close still awaiting funding settles after restart',async t=>{
  const dir=mkdtempSync(join(tmpdir(),'paired-funding-'));
  t.after(()=>rmSync(dir,{recursive:true,force:true}));
  let db=new PairedStore(dir,pairedConfig(5));
  const run=new PairedSession(db,5,at(0));frames().forEach(r=>run.market(r));run.market(moved);run.market(target);
  assert.equal(db.unsettled().length,1);db.close();
  db=new PairedStore(dir,pairedConfig(5));
  try {
    const resumed=new PairedSession(db,5,at(5000));await resumed.fund(funding);
    const [p]=db.pairs();assert.equal(p.reference.status,'closed');assert.equal(typeof p.reference.netUsdt,'number');
    assert.equal(p.decision,'expired');assert.equal(db.unsettled().length,0);
  } finally { db.close(); }
});

test('two distinct opportunities can await concurrent responses returned in reverse order',t=>{
  const dir=mkdtempSync(join(tmpdir(),'paired-concurrent-')),db=new PairedStore(dir,pairedConfig(5));
  t.after(()=>{db.close();rmSync(dir,{recursive:true,force:true});});
  const run=new PairedSession(db,5,at(0));
  const bids:number[][]=[],asks:number[][]=[];
  for (let i=0;i<35;i++) {
    const b=9990-i*10,a=10000+i*10;
    bids.push([b,(i===0?4000:1000)/b]);asks.push([a,(i===0?4000:1000)/a]);
  }
  const rows=[row('snapshot',0,{lastUpdateId:100,bids,asks}),depth(0,101),depth(500,102),
    trade(1000,1,10000),trade(1001,2,9990),trade(1002,3,9980),trade(1003,4,9978)];
  const ops=rows.flatMap(r=>run.market(r));
  assert.equal(ops.length,2);assert.ok(db.pairs().every(p=>p.decision==='pending'));
  run.reply(ops[1].signal.id,{outcome:'on_time',choice:'entrar',elapsedMs:100},at(1103));
  run.reply(ops[0].signal.id,{outcome:'on_time',choice:'pasar',elapsedMs:200},at(1202));
  const pairs=db.pairs();
  assert.deepEqual(pairs.map(p=>p.decision),['skipped','approved']);
  assert.equal(pairs[1].bot.signalId,ops[1].signal.id);
});
