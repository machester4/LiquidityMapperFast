import {setTimeout as delay} from 'node:timers/promises';
import WebSocket from 'ws';
import {buildBinanceRequest, buildBinanceSubscription} from '../../adapters/binance.mts';
import {instrument, type MarketRecord} from './signal-feed.mts';

/** Capture a single connected pair. A new connection gets its own REST snapshot and buffers. */
async function connected(signal: AbortSignal, accept: (r: MarketRecord) => boolean) {
  const sockets: WebSocket[] = [];
  const cancel = new AbortController();
  const openedAt = performance.now();
  const seen = {depth:openedAt, aggTrade:openedAt};
  let seeding = false, done = false;
  let resolveSession!: (reason: string) => void;
  let rejectSession!: (error: unknown) => void;
  const ending = new Promise<string>((resolve, reject) => { resolveSession = resolve; rejectSession = reject; });
  function end(reason: string) {
    if (done) return;
    done = true;
    resolveSession(reason);
  }
  function deliver(r: MarketRecord) {
    if (done) return;
    // Storage and reducer failures are fatal. A feed interruption alone is recoverable.
    try { if (accept(r)) end('resync_required'); }
    catch (error) { done = true; rejectSession(error); }
  }
  async function seed() {
    const request = buildBinanceRequest('depth', {...instrument, limit:1000});
    let data: unknown;
    try {
      const response = await fetch(request.url, {signal:AbortSignal.any([cancel.signal, AbortSignal.timeout(8000)])});
      if (!response.ok) { end('snapshot_http_' + response.status); return; }
      data = await response.json();
    } catch { end('snapshot_unavailable'); return; }
    deliver({kind:'snapshot', monoMs:performance.now(), wallMs:Date.now(), data});
  }
  const onAbort = () => end('stop');
  signal.addEventListener('abort', onAbort, {once:true});
  const watchdog = setInterval(() => {
    const now = performance.now();
    if (now - seen.depth > 15_000 || now - seen.aggTrade > 15_000) end('stream_idle');
  }, 1000);
  try {
    for (const channel of ['depth','aggTrade'] as const) {
      const socket = new WebSocket(buildBinanceSubscription(channel, instrument).url);
      sockets.push(socket);
      socket.on('close', () => end(channel + '_closed'));
      socket.on('error', () => end(channel + '_error'));
      socket.on('message', raw => {
        const monoMs = performance.now(), wallMs = Date.now();
        if (done) return;
        if (!(raw instanceof Uint8Array)) { end('invalid_wire_frame'); return; }
        let data: unknown;
        try { data = JSON.parse(Buffer.from(raw).toString('utf8')); }
        catch { end('invalid_wire_frame'); return; }
        seen[channel] = monoMs;
        deliver({kind:channel, monoMs, wallMs, data});
        if (!done && channel === 'depth' && !seeding) { seeding = true; void seed(); }
      });
    }
    if (signal.aborted) onAbort();
    return await ending;
  } finally {
    done = true;
    clearInterval(watchdog);
    signal.removeEventListener('abort', onAbort);
    cancel.abort();
    for (const socket of sockets) socket.terminate();
  }
}

/** Raw reset records make connection boundaries reproducible, even when the exchange replays a trade. */
export async function captureSignals(signal: AbortSignal, accept: (r: MarketRecord) => boolean) {
  let backoff = 500;
  while (!signal.aborted) {
    const started = performance.now();
    const reason = await connected(signal, accept);
    if (signal.aborted) break;
    accept({kind:'reset', monoMs:performance.now(), wallMs:Date.now(), data:{reason}});
    if (performance.now() - started > 15_000) backoff = 500;
    try { await delay(backoff, undefined, {signal}); }
    catch (error) { if (!signal.aborted) throw error; }
    backoff = Math.min(backoff * 2, 10_000);
  }
}
