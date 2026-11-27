import type { BinanceBook } from './binance-book.mts';
import type { normalizeBinanceAggTrade } from '../../adapters/binance.mts';

export const signalConfig = Object.freeze({
  version: 'btc-usdm-zones-v1', instrument: 'BTCUSDT', widthUsdt: 10, neighbours: 10,
  minimumRatio: 3, persistenceMs: 1000, confirmations: 2, maximumBookAgeMs: 1000,
});
type Side = 'bid' | 'ask';
type Trade = ReturnType<typeof normalizeBinanceAggTrade>;
interface Band {
  side: Side;
  lower: number;
  visibleUsdt: number;
  medianUsdt: number;
  since: number;
}
interface TradeStamp { id: string; price: number; exchangeMs: number; receivedMs: number; monoMs: number }
interface Touch {
  band: Band;
  persistenceMs: number;
  touch: TradeStamp;
  touchBookSequence: number;
  firstOutside?: TradeStamp;
}
export interface EligibleSignal {
  id: string;
  configVersion: string;
  instrument: string;
  strategy: 'bounce' | 'breakout';
  direction: 'long' | 'short';
  side: Side;
  lower: number;
  upperExclusive: number;
  visibleUsdtAtTouch: number;
  medianUsdtAtTouch: number;
  persistenceMsAtTouch: number;
  touchBookSequence: number;
  triggerBookSequence: number;
  touch: TradeStamp;
  confirmations: [TradeStamp, TradeStamp];
  triggerMonoMs: number;
  triggerWallMs: number;
}

const width = signalConfig.widthUsdt;
function index(price: number) { return Math.floor(price / width); }

function coversOuterBand(book: BinanceBook, side: Side, outer: number) {
  return side === 'ask' ? (outer + 1) * width <= book.coverage.ask : outer * width >= book.coverage.bid;
}

function bandTotals(book: BinanceBook, side: Side) {
  const totals = new Map<number, number>();
  const {prices, sizes, n} = (side === 'bid' ? book.bids : book.asks).sorted();
  for (let i = 0; i < n; i++) {
    const key = index(prices[i]);
    totals.set(key, (totals.get(key) ?? 0) + prices[i] * sizes[i]);
  }
  return totals;
}

/** The reference is the ten spatial neighbours, not the nearest ten nonempty buckets.
 * The best-price bucket belongs to this side; prices through the spread contribute zero.
 * At the outer snapshot boundary we never replace unknown neighbours with farther known ones. */
function qualifying(book: BinanceBook, side: Side, best: number, previous: Map<number, Band>, now: number) {
  const totals = bandTotals(book, side);
  const inner = index(best);
  const step = side === 'ask' ? 1 : -1;
  const result = new Map<number, Band>();
  for (const [key, visibleUsdt] of totals) {
    const distance = (key - inner) * step;
    const start = Math.max(0, distance - signalConfig.neighbours / 2);
    const outer = inner + (start + signalConfig.neighbours) * step;
    if (!coversOuterBand(book, side, outer)) continue;
    const values: number[] = [];
    for (let offset = start; offset <= start + signalConfig.neighbours; offset++) {
      const neighbour = inner + step * offset;
      if (neighbour !== key) values.push(totals.get(neighbour) ?? 0);
    }
    values.sort((a,b) => a-b);
    const medianUsdt = (values[4] + values[5]) / 2;
    if (medianUsdt > 0 && visibleUsdt >= signalConfig.minimumRatio * medianUsdt) {
      result.set(key, {side, lower: key * width, visibleUsdt, medianUsdt, since: previous.get(key)?.since ?? now});
    }
  }
  return result;
}

/** Per-zone state. A confirmed touch freezes the observed zone before consumption can empty it. */
export class SignalDetector {
  private qualified = {bid: new Map<number, Band>(), ask: new Map<number, Band>()};
  private pending = new Map<string, Touch>();
  private previousTradeBand?: number;
  private topWindow = {bid:false, ask:false};
  touches = 0;

  reset() {
    this.qualified.bid.clear();
    this.qualified.ask.clear();
    this.pending.clear();
    this.previousTradeBand = undefined;
    this.topWindow = {bid:false, ask:false};
  }

  depth(book: BinanceBook, at: number) {
    const bids = book.bids.sorted(), asks = book.asks.sorted();
    const bestBid = bids.prices[bids.n-1], bestAsk = asks.prices[0];
    if (!bids.n || !asks.n || bestBid >= bestAsk ||
        bestBid < book.coverage.bid || bestAsk > book.coverage.ask) throw new Error('book_coverage_lost');
    const bid = coversOuterBand(book, 'bid', index(bestBid) - signalConfig.neighbours);
    const ask = coversOuterBand(book, 'ask', index(bestAsk) + signalConfig.neighbours);
    // Refresh on loss, not on every update of a snapshot that is naturally too shallow.
    if ((this.topWindow.bid && !bid) || (this.topWindow.ask && !ask)) throw new Error('neighbour_coverage_lost');
    this.topWindow = {bid, ask};
    this.qualified.bid = qualifying(book, 'bid', bestBid, this.qualified.bid, at);
    this.qualified.ask = qualifying(book, 'ask', bestAsk, this.qualified.ask, at);
  }

  trade(trade: Trade, at: number, sequence: number): EligibleSignal[] {
    const tick: TradeStamp = {id:trade.tradeId, price:trade.price, exchangeMs:trade.sourceTimestamp,
      receivedMs:trade.receivedAt, monoMs:at};
    const key = index(tick.price);
    const signals: EligibleSignal[] = [];
    for (const [zoneId, episode] of this.pending) {
      const {band} = episode;
      const zone = index(band.lower);
      if (key === zone) {
        episode.firstOutside = undefined;
        continue;
      }
      const above = key > zone;
      const first = episode.firstOutside;
      if (!first || (index(first.price) > zone) !== above) {
        episode.firstOutside = tick;
        continue;
      }
      const breakout = (band.side === 'ask') === above;
      signals.push({
        id: [signalConfig.instrument, signalConfig.version, band.side, band.lower, episode.touch.id, tick.id].join('/'),
        configVersion:signalConfig.version, instrument:signalConfig.instrument,
        strategy:breakout ? 'breakout' : 'bounce', direction:above ? 'long' : 'short',
        side:band.side, lower:band.lower, upperExclusive:band.lower + width,
        visibleUsdtAtTouch:band.visibleUsdt, medianUsdtAtTouch:band.medianUsdt, persistenceMsAtTouch:episode.persistenceMs,
        touchBookSequence:episode.touchBookSequence, triggerBookSequence:sequence, touch:episode.touch,
        confirmations:[first, tick], triggerMonoMs:at, triggerWallMs:trade.receivedAt,
      });
      this.pending.delete(zoneId);
      const stillQualified = this.qualified[band.side].get(zone);
      if (stillQualified) stillQualified.since = at;
    }
    if (key !== this.previousTradeBand) {
      for (const side of ['bid','ask'] as const) {
        const band = this.qualified[side].get(key);
        const zoneId = side + ':' + key;
        if (!band || at - band.since < signalConfig.persistenceMs || this.pending.has(zoneId)) continue;
        this.touches++;
        this.pending.set(zoneId, {band:{...band}, persistenceMs:at - band.since, touch:tick, touchBookSequence:sequence});
      }
    }
    this.previousTradeBand = key;
    return signals;
  }
}
