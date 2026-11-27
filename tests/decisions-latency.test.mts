import test from 'node:test';
import assert from 'node:assert/strict';
import {measureDecision, question, summarize} from '../src/server/scalping/latency-probe.mts';
import {ProbeBook} from '../src/server/scalping/probe-book.mts';
import {normalizeBinanceDepth, normalizeBinanceDepthDelta} from '../src/adapters/binance.mts';

const valid = {answers:[{name:question.name, type:'choice', choice:'entrar'}]};
async function measurement(ms: number, data: unknown = valid, status = 200) {
  return measureDecision(10, {}, 'test', async () => Response.json(data, {status}), () => ms + 10);
}

test('deadline is inclusive at 3,000 ms from trigger, including body decoding', async () => {
  assert.equal((await measurement(500)).outcome, 'on_time');
  assert.equal((await measurement(1_134)).outcome, 'on_time');
  assert.equal((await measurement(3_000)).outcome, 'on_time');
  assert.equal((await measurement(3_001)).outcome, 'late');
  assert.equal((await measurement(3_000.001)).outcome, 'late');
  let now = 50;
  const stream = new ReadableStream({start(controller) {
    controller.enqueue(new TextEncoder().encode(JSON.stringify(valid)));
    setImmediate(() => {now = 3_001; controller.close();});
  }});
  const result = await measureDecision(0, {}, 'test', async () => new Response(stream), () => now);
  assert.equal(result.outcome, 'late');
});

test('errors, malformed answers and refusals have distinct outcomes and no raw server errors', async () => {
  assert.equal((await measurement(10, {answers:[{type:'refusal', name:question.name}]})).outcome, 'refusal');
  for (const data of [{}, {answers:[{type:'choice', name:'wrong', choice:'entrar'}]},
    {status:'incomplete', ...valid}, {answers:[...valid.answers, ...valid.answers]}]) {
    assert.equal((await measurement(10, data)).outcome, 'invalid_response');
  }
  const http = await measurement(80, {error:{code:'invalid_api_key', message:'do not record raw errors'}}, 401);
  assert.equal(http.errorCode, 'invalid_api_key');
  assert.ok(!JSON.stringify(http).includes('do not record'));
  const fault = await measureDecision(0, {}, 'test', async () => {throw new TypeError('network');}, () => 10);
  assert.equal(fault.outcome, 'network_error');
  const s = summarize([await measurement(220), await measurement(3_030), http]);
  assert.equal(s.onTimeFractionOfAttempts, 1 / 3);
  assert.deepEqual(s.validLatencyMs, {p50:220,p95:3030,min:220,max:3030});
  assert.equal(summarize([http]).validLatencyMs.p50, null);
});

test('snapshot must bridge, then deltas must be continuous; a duplicate cannot alter a quote', () => {
  const book = new ProbeBook();
  book.snapshot(normalizeBinanceDepth({lastUpdateId:100,bids:[[99,1]],asks:[[101,2]]}));
  assert.equal(book.evidence('ask', 0), null);
  const delta = (U:number, u:number, pu:number, price:number) =>
    normalizeBinanceDepthDelta({U,u,pu,b:[[price,1]],a:[]});
  book.delta(delta(98,102,90,100), 20);
  assert.equal(book.evidence('ask', 21)?.bestBid,100);
  book.delta(delta(98,102,90,101), 22);
  assert.equal(book.evidence('ask', 23)?.bestBid,100);
  assert.throws(() => book.delta(delta(109,112,107,100), 30), /gap/);
});
