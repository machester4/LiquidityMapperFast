import assert from 'node:assert/strict';
import test from 'node:test';
import {BinanceBook} from '../src/server/scalping/binance-book.mts';
import {PaperBroker, type PaperEvent, type Closed, type EntryRequest} from '../src/server/scalping/paper-broker.mts';
import {settle, loadFunding, readFunding, type FundingHistory} from '../src/server/scalping/paper-funding.mts';

const epoch=1_700_000_000_000;
const at=(ms:number)=>({monoMs:ms,wallMs:epoch+ms});
const request=(direction:EntryRequest['direction']='long',signalId='s1'):EntryRequest=>({signalId,direction,strategy:'bounce',arm:'reference'});
type Levels = [number,number][];
function book(bids: Levels, asks: Levels, ms=0) {
  const value = new BinanceBook();
  for (const [price,size] of bids) value.bids.set(price,size);
  for (const [price,size] of asks) value.asks.set(price,size);
  value.lastDepthAt=ms; value.synchronized=true; value.sequence=101+ms;
  return value;
}
function setup(fee=5) {
  const events: PaperEvent[]=[];
  return {events,broker:new PaperBroker(fee,e=>events.push(e))};
}
function close(a:number,b:number) { assert.ok(Math.abs(a-b)<1e-9,String(a)+' vs '+String(b)); }
const history:FundingHistory={status:'verified',fromMs:epoch,throughMs:epoch+200_000,
  payments:[{symbol:'BTCUSDT',fundingTime:epoch+50,fundingRate:0.0001,markPrice:100}]};

function twoLevels(side:'long'|'short') {
  const {broker,events}=setup();
  const buy=side==='long';
  const start=buy ? book([[99.88,50],[99.89,4]],[[100.1,20],[99.9,5]]) :
    book([[99.9,20],[100.1,5]],[[100.12,50],[100.11,4]]);
  broker.enter(request(side),at(0),start);
  assert.equal(events.length,1);
  const end=buy ? book([[100.4,20],[100.6,4]],[[100.7,50]],100) :
    book([[99.3,50]],[[99.6,20],[99.4,4]],100);
  broker.bookChanged(at(100),end);
  const result=events.at(-1)!;
  assert.equal(result.status,'closed');
  return result;
}
for (const side of ['long','short'] as const) {
  test(side+' market entry and exit across two levels reconcile with hand calculations including funding',()=>{
    const p=twoLevels(side), buy=side==='long';
    assert.equal(p.reason,'target');
    assert.deepEqual(p.entry.levels.map(l=>l.price),buy ? [99.9,100.1]:[100.1,99.9]);
    assert.deepEqual(p.exit.levels.map(l=>l.price),buy ? [100.6,100.4]:[99.4,99.6]);
    close(p.entry.btc,10); close(p.exit.btc,10); close(p.entry.average,100);
    close(p.exit.average,buy?100.48:99.52); close(p.grossUsdt,4.8);
    close(p.entry.feeUsdt,0.5); close(p.exit.feeUsdt,buy?0.5024:0.4976);
    const r=settle(p,[history]);
    assert.equal(r.status,'closed'); close(r.fundingUsdt,buy?-0.1:0.1); close(r.netUsdt,buy?3.6976:3.9024);
  });
}
for (const [side,level,why] of [['long',100.30,'target'],['long',99.85,'stop'],['short',99.70,'target'],
    ['short',100.15,'stop'],['short',101,'stop'],['long',97,'stop']] as const) {
  test(side+' first executable threshold at '+level,()=>{
    const {events,broker}=setup();
    const buy=side==='long';
    broker.enter(request(side),at(0),book([[buy?99.99:100,100]],[[buy?100:100.01,100]]));
    const next=book([[buy?level:level-0.01,30]],[[buy?level+0.01:level,30]],20);
    broker.bookChanged(at(20),next);
    const p=events.at(-1)!; assert.equal(p.status,'closed');
    assert.equal(p.reason,why); close(p.exit.average,level); assert.equal(p.exit.bookSequence,121);
  });
}

test('best bid alone cannot trigger a close; full-size exit must reach the target',()=>{
  const {events,broker}=setup();
  broker.enter(request(),at(0),book([[99.99,100]],[[100,100]]));
  broker.bookChanged(at(2),book([[100.6,1],[100,30]],[[100.8,20]],2));
  assert.equal(events.length,1);
  broker.bookChanged(at(3),book([[100.6,5],[100,30]],[[100.8,20]],3));
  assert.equal(events.at(-1)?.status,'closed');
});

test('overlapping signals and bot/reference arms have independent entries, quantities, timers and executions',()=>{
  const {events,broker}=setup();
  const first=book([[99.99,100]],[[100,100]]);
  const second=book([[100,100]],[[100.1,100]],200);
  const req=request();
  broker.enter(req,at(0),first);
  broker.enter(req,at(100),first); // retransmission
  broker.enter({...req,arm:'decisions'},at(200),second);
  broker.enter(request('long','s2'),at(300),second);
  broker.bookChanged(at(400),second);
  assert.equal(events.length,3);
  const unchanged=book([[100,100]],[[100.1,100]],179900);
  broker.advance(179999,unchanged); assert.equal(events.length,3);
  broker.advance(180000,unchanged); broker.advance(180199,unchanged); assert.equal(events.length,4);
  broker.advance(180250,unchanged); broker.advance(180350,unchanged);
  const closed=events.filter((e):e is Closed=>e.status==='closed');
  assert.deepEqual(closed.map(p=>p.exit.monoMs),[180000,180200,180300]);
  assert.deepEqual(closed.map(p=>p.reason),['timeout','timeout','timeout']);
  assert.notEqual(closed[0].entry.btc,closed[1].entry.btc);
  assert.equal(closed[0].exit.wallMs,epoch+180000);
});

test('expired timer closes against last fresh book before applying a late or simultaneous price jump',()=>{
  const {events,broker}=setup(); broker.enter(request(),at(0),book([[99.99,100]],[[100,100]]));
  const last=book([[100.01,50]],[[100.02,80]],179950);
  broker.advance(180500,last);
  broker.bookChanged(at(180500),book([[103,50]],[[104,80]],180500));
  const p=events.at(-1)!; assert.equal(p.status,'closed');
  assert.equal(p.reason,'timeout'); close(p.exit.average,100.01); assert.equal(p.exit.monoMs,180000);
});

test('incomplete entry, exit, stale book, gap or capture end never becomes a completed round trip',()=>{
  const good=book([[99.99,100]],[[100,100]]);
  for (const reason of ['entry_depth','exit_depth','book_stale','book_gap','capture_end','book_unavailable'] as const) {
    const {events,broker}=setup();
    const entry=reason==='entry_depth' ? book([[99.99,100]],[[100,9]]) : reason==='book_unavailable' ? undefined : good;
    broker.enter(request(),at(0),entry);
    if (reason==='exit_depth') broker.bookChanged(at(20),book([[99.99,0.1]],[[100,100]],20));
    if (reason==='book_stale') broker.advance(180000,good);
    if (reason==='book_gap' || reason==='capture_end') broker.interrupt(at(20),reason);
    const last=events.at(-1)!; assert.equal(last.status,'incomplete'); assert.equal(last.reason,reason);
    assert.equal(events.some(e=>e.status==='closed'),false);
  }
});

test('funding uses entry-inclusive exit-exclusive boundaries, signed rate, and requires published evidence',()=>{
  const p=twoLevels('long');
  const both:FundingHistory={...history,payments:[0,100].map(ms=>({...history.payments[0],fundingTime:epoch+ms,fundingRate:-0.0001}))};
  const r=settle(p,[both]); assert.equal(r.status,'closed'); close(r.fundingUsdt,0.1);
  assert.equal(settle(p,[]).netUsdt,null);
  assert.equal(settle(p,[{...history,status:'unavailable'}]).netUsdt,null);
  assert.equal(settle(p,[{...history,throughMs:epoch+99}]).netUsdt,null);
  assert.equal(settle(p,[{...history,positionIds:['reference/other']}]).netUsdt,null);
  assert.equal(settle(p,[{...history,payments:[{...history.payments[0],markPrice:null}]}]).netUsdt,null);
  const empty=settle(p,[{...history,payments:[]}]); assert.equal(empty.status,'closed'); close(empty.fundingUsdt,0);
});

test('public funding lookup validates symbol, chronology and marks missing data as unavailable',async()=>{
  const call=(data:unknown)=>loadFunding(epoch,epoch+100,async url=>{
    assert.equal(new URL(String(url)).searchParams.get('symbol'),'BTCUSDT');
    return new Response(JSON.stringify(data),{status:200});
  });
  assert.deepEqual((await call([])).payments,[]);
  const verified=await call([{...history.payments[0],fundingRate:'0.0001',markPrice:'100'}]);
  assert.deepEqual(readFunding(verified),{...history,throughMs:epoch+100});
  assert.equal((await call([{...history.payments[0],symbol:'ETHUSDT'}])).status,'unavailable');
  assert.equal((await call([...history.payments,...history.payments])).status,'unavailable');
  assert.equal((await loadFunding(epoch,epoch+100,async()=>new Response('',{status:429}))).status,'unavailable');
  assert.throws(()=>readFunding({...history,throughMs:epoch-1}));
});
