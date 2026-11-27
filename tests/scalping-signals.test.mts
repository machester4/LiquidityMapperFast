import test from 'node:test';
import assert from 'node:assert/strict';
import {SignalFeed, readRecord, type MarketRecord} from '../src/server/scalping/signal-feed.mts';
import type {EligibleSignal} from '../src/server/scalping/signal-detector.mts';

const origin = 1795795200000;
const symbol = 'BTCUSDT';
type Side = 'bid' | 'ask';
const row = (kind: MarketRecord['kind'], at: number, data: unknown): MarketRecord =>
  ({kind, monoMs:at, wallMs:origin + at, data});
function snapshot(side: Side = 'ask', wallNotional = 3000) {
  const bids: number[][] = [], asks: number[][] = [];
  for (let offset = 0; offset < 31; offset++) {
    const bid = 990 - offset * 10, ask = 1000 + offset * 10;
    bids.push([bid, (offset === 0 && side === 'bid' ? wallNotional : 1000) / bid]);
    asks.push([ask, (offset === 0 && side === 'ask' ? wallNotional : 1000) / ask]);
  }
  return {lastUpdateId:100, bids, asks};
}

class Scenario {
  readonly feed = new SignalFeed();
  readonly rows: MarketRecord[] = [];
  readonly signals: EligibleSignal[] = [];
  private sequence = 100;
  private tradeId = 0;
  add(record: MarketRecord) {
    this.rows.push(record);
    const signals = this.feed.accept(record);
    this.signals.push(...signals);
    return signals;
  }
  depth(at: number, asks: number[][] = [], bids: number[][] = [], previous = this.sequence) {
    const u = ++this.sequence;
    return this.add(row('depth',at,{e:'depthUpdate',s:symbol,E:origin+at,U:u,u,pu:previous,b:bids,a:asks}));
  }
  trade(at: number, price: number, gap = 0) {
    this.tradeId += 1 + gap;
    return this.add(row('aggTrade', at, {e:'aggTrade',s:symbol,a:this.tradeId,p:price,q:0.1,T:origin+at,m:true}));
  }
  start(book = snapshot()) {
    this.add(row('snapshot',0,book));
    this.depth(0);
    this.depth(500);
  }
}

for (const [side, outside, strategy, direction] of [
  ['ask',999,'bounce','short'], ['ask',1010,'breakout','long'],
  ['bid',989,'breakout','short'], ['bid',1000,'bounce','long'],
] as const) {
  test(side + ' ' + strategy + ' has one stable ID and starts the clock on the second distinct message', () => {
    const s = new Scenario(); s.start(snapshot(side, 3100));
    s.trade(1000, side === 'ask' ? 1000 : 990);
    s.trade(1030,outside);
    s.add(s.rows.at(-1)!);
    s.trade(1050,outside);
    assert.equal(s.signals.length,1);
    const [found] = s.signals;
    assert.equal(found.strategy,strategy); assert.equal(found.direction,direction);
    assert.equal(found.side,side); assert.equal(found.triggerMonoMs,1050);
    assert.equal(found.triggerWallMs,origin+1050); assert.equal(found.persistenceMsAtTouch,1000);
    assert.deepEqual(found.confirmations.map(t=>t.id),[symbol+':2',symbol+':3']);
    const copy = new SignalFeed();
    assert.deepEqual(s.rows.flatMap(r=>copy.accept(r)),s.signals);
  });
}

test('inclusive 3× and 1000 ms; early touch does not roll over and a ratio dip restarts the second', () => {
  const s = new Scenario(); s.start(snapshot('ask',3000));
  s.trade(999,1000); s.trade(1000,1001); s.trade(1001,999); s.trade(1002,998);
  assert.equal(s.signals.length,0);
  s.depth(1010,[[1000,2.999]]);
  s.depth(1020,[[1000,3]]);
  s.depth(1600);
  s.trade(2019,1000); s.trade(2020,999); s.trade(2021,998);
  assert.equal(s.signals.length,0);
  s.trade(2022,1000); s.trade(2023,999); s.trade(2024,998);
  assert.equal(s.signals.length,1);
  assert.equal(s.signals[0].visibleUsdtAtTouch,3000);
  assert.equal(s.signals[0].medianUsdtAtTouch,1000);
});

test('touch freezes the wall; inside cancels one confirmation and a side change replaces it', () => {
  const s = new Scenario(); s.start();
  s.trade(1000,1001);
  s.depth(1010,[[1000,0]]);
  s.trade(1020,999); s.trade(1030,1000); s.trade(1040,1010); s.trade(1050,999);
  assert.equal(s.signals.length,0);
  s.trade(1060,998);
  assert.equal(s.signals[0].strategy,'bounce'); assert.equal(s.signals[0].touch.id,symbol+':1');
  assert.deepEqual(s.signals[0].confirmations.map(t=>t.id),[symbol+':5',symbol+':6']);
});

test('a second signal needs a fresh uninterrupted second followed by a new touch and two confirms', () => {
  const s = new Scenario(); s.start();
  s.trade(1000,1000); s.trade(1001,999); s.trade(1002,998);
  s.depth(1300); s.trade(1802,1001); s.depth(1950);
  s.trade(2003,999); s.trade(2004,998);
  assert.equal(s.signals.length,1);
  s.trade(2005,1001); s.trade(2006,1010); s.trade(2007,1011);
  assert.equal(s.signals.length,2);
  assert.notEqual(s.signals[0].id,s.signals[1].id);
  assert.equal(s.signals[1].persistenceMsAtTouch,1003);
});

test('the ten closest same-side spatial neighbours include empty known bands and both price directions', () => {
  const s = new Scenario(), book = snapshot();
  // Wall at 1060; five lower neighbour bands are empty and five upper ones have notional 1000.
  book.asks = book.asks.filter(([price])=>price <= 1000 || price >= 1060);
  book.asks.find(([p])=>p === 1060)![1] = 1600/1060;
  s.start(book);
  s.trade(1000,1062); s.trade(1005,1058); s.trade(1010,1057);
  assert.equal(s.signals.length,1);
  assert.equal(s.signals[0].medianUsdtAtTouch,500);
});

test('a zero median or missing outer snapshot coverage cannot qualify a band', () => {
  for (const variant of ['empty','edge']) {
    const s = new Scenario(), book = snapshot();
    book.asks = variant === 'empty' ? [book.asks[0],book.asks.at(-1)!] : book.asks.slice(0,8);
    s.start(book); s.trade(1000,1000); s.trade(1001,999); s.trade(1002,998);
    assert.equal(s.signals.length,0);
  }
});

test('duplicate depth does not change a wall; trade ID gaps break pending confirmations', () => {
  const s = new Scenario(); s.start();
  const prev = s.rows.at(-1)!;
  s.add({...prev, data:{...Object(prev.data),a:[[1000,0]]}});
  s.trade(1000,1001); s.trade(1003,999); s.trade(1005,998,1);
  assert.equal(s.feed.stats.tradeGaps,1); assert.equal(s.feed.stats.duplicateDepth,1);
  assert.equal(s.signals.length,0);
  s.depth(1300); s.depth(1950);
  s.trade(2005,1000); s.trade(2010,999); s.trade(2011,998);
  assert.equal(s.signals.length,1);
});

test('depth gap and reconnect discard old touches; a fresh snapshot, bridge and full second are required', () => {
  const s = new Scenario(); s.start();
  s.trade(1000,1000); s.trade(1010,999); s.depth(1015,[],[],3);
  assert.equal(s.feed.needsRecovery,true);
  s.trade(1020,998); s.add(row('reset',1021, {reason:'reconnect'}));
  s.add(row('snapshot',1022,{...snapshot(),lastUpdateId:103}));
  s.depth(1023); s.trade(1030,1000); s.trade(1031,999); s.trade(1032,998);
  assert.equal(s.signals.length,0);
  s.depth(1700);
  s.trade(2023,1000); s.trade(2024,999); s.trade(2025,998);
  assert.equal(s.signals.length,1);
  assert.equal(s.feed.stats.syncs,2);
});

test('pre-snapshot buffered depth is observable only at the snapshot reception time', () => {
  const s = new Scenario();
  s.depth(0);
  s.add(row('snapshot',1200,snapshot()));
  s.trade(1201,1000); s.trade(1202,999); s.trade(1203,998);
  assert.equal(s.signals.length,0);
  s.depth(1900); s.trade(2200,1000); s.trade(2201,999); s.trade(2202,998);
  assert.equal(s.signals[0].persistenceMsAtTouch,1000);
});

test('silence invalidates candidate observations, and a capture with backwards time is refused', () => {
  const s = new Scenario(); s.start();
  s.trade(1000,1000); s.trade(1001,999); s.trade(1600,998);
  assert.equal(s.signals.length,0); assert.equal(s.feed.needsRecovery,true);
  assert.equal(s.feed.stats.staleBooks,1);
  assert.throws(()=>s.trade(1500,998),/non_monotonic/);
  assert.throws(()=>readRecord({kind:'depth', monoMs:NaN, wallMs:1, data:{}}),/invalid_capture/);
});

test('an untouched wall loses its eligibility when only the neighbours increase', () => {
  const s = new Scenario(); s.start();
  const neighbours = snapshot().asks.slice(1,11);
  s.depth(1200,neighbours.map(([price])=>[price,2000/price]));
  s.trade(1250,1001); s.trade(1260,999); s.trade(1270,998);
  assert.equal(s.signals.length,0);
  s.depth(1300,neighbours);
  s.depth(1850);
  s.trade(2300,1001); s.trade(2310,999); s.trade(2320,998);
  assert.equal(s.signals.length,1);
});

test('two separate walls can have overlapping episodes; each signal keeps its own touch', () => {
  const s = new Scenario(), book = snapshot('ask',4000);
  book.bids[0][1] = 4000 / book.bids[0][0];
  s.start(book);
  s.trade(1000,1000); // ask touch
  s.trade(1001,990);  // bid touch and first confirmation of ask bounce
  s.trade(1002,980);  // ask confirmed; first confirmation of bid breakout
  s.trade(1003,978);  // bid confirmed
  assert.deepEqual(s.signals.map(x=>[x.side,x.touch.id,x.strategy]),[
    ['ask','BTCUSDT:1','bounce'],['bid','BTCUSDT:2','breakout'],
  ]);
  assert.equal(s.feed.stats.touches,2);
});

test('malformed wire metadata invalidates the book without inventing a confirmation', () => {
  const s = new Scenario(); s.start();
  s.trade(1000,1000); s.trade(1001,999);
  s.add(row('aggTrade',1002,{e:'aggTrade',s:symbol,a:'bad id',p:999,q:1,T:origin+1002,m:true}));
  assert.equal(s.feed.needsRecovery,true);
  assert.equal(s.feed.stats.invalidFrames,1);
  s.trade(1003,998);
  assert.equal(s.signals.length,0);
});

test('movement beyond the usable neighbour window requests a fresh snapshot before another touch', () => {
  const s = new Scenario(), book = snapshot();
  s.start(book);
  s.trade(1000,1000); s.trade(1010,999);
  s.depth(1020,book.asks.filter(([p])=>p < 1200).map(([p])=>[p,0]));
  assert.equal(s.feed.needsRecovery,true);
  assert.equal(s.feed.stats.coverageRefreshes,1);
  s.trade(1021,999);
  s.add(row('snapshot',1030,{...book,lastUpdateId:103}));
  s.depth(1031);
  s.trade(1050,1000); s.trade(1060,999); s.trade(1070,998);
  assert.equal(s.signals.length,0);
  s.depth(1600); s.trade(2031,1000); s.trade(2040,999); s.trade(2050,998);
  assert.equal(s.signals.length,1);
});
