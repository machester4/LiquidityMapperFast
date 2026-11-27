import { BookSide } from '../../shared/book-side.ts';
import { normalizeBinanceDepth, normalizeBinanceDepthDelta } from '../../adapters/binance.mts';

type Snapshot = ReturnType<typeof normalizeBinanceDepth>;
type Delta = ReturnType<typeof normalizeBinanceDepthDelta>;
type Side = 'bid' | 'ask';
const bandWidth = 10;
interface Band {lower: number; visibleUsdt: number; neighbourMedianUsdt: number; ratio: number | null; persistenceMs: number}

/** Finite benchmark sessions fail closed on a sequence gap. A new run takes a fresh snapshot. */
export class ProbeBook {
  readonly bids = new BookSide();
  readonly asks = new BookSide();
  sequence = 0;
  synchronized = false;
  private coverage = {bid: Infinity, ask: -Infinity};
  private zones: Partial<Record<Side, Band>> = {};
  private since: Partial<Record<Side, number>> = {};
  private lastDepthAt = 0;

  snapshot(value: Snapshot) {
    this.bids.clear(); this.asks.clear();
    this.synchronized = false; this.zones = {}; this.since = {};
    this.apply(value);
    this.sequence = value.sequence;
    this.coverage = {bid: Math.min(...this.bids.keys()), ask: Math.max(...this.asks.keys())};
  }

  private apply(value: Snapshot | Delta) {
    for (const [side, levels] of [[this.bids, value.bids], [this.asks, value.asks]] as const) {
      for (const {price, amount} of levels) {
        if (!(price > 0) || amount < 0) throw new Error('invalid_book_level');
        if (amount === 0) side.delete(price); else side.set(price, amount);
      }
    }
  }

  delta(value: Delta, at: number) {
    if (!this.sequence) throw new Error('snapshot_required');
    if (value.sequence < this.sequence || (value.sequence === this.sequence && this.synchronized)) return;
    const bridged = value.previousSequence === this.sequence ||
      (!this.synchronized && value.firstUpdate <= this.sequence && value.sequence >= this.sequence);
    if (!bridged) throw new Error('depth_sequence_gap');
    this.apply(value);
    this.sequence = value.sequence;
    this.synchronized = true;
    this.lastDepthAt = at;
    for (const side of ['bid', 'ask'] as const) this.sampleBand(side, at);
  }

  private sampleBand(side: Side, at: number) {
    const {prices, sizes, n} = (side === 'bid' ? this.bids : this.asks).sorted();
    if (!n) throw new Error('empty_book');
    // Choose the nearest fully one-sided band. The next ten bands lie farther into the same side.
    const first = side === 'bid' ? Math.floor(prices[n - 1] / bandWidth) - 1 : Math.ceil(prices[0] / bandWidth);
    const direction = side === 'bid' ? -1 : 1;
    const outer = (first + direction * 10) * bandWidth;
    if (side === 'bid' ? outer < this.coverage.bid : outer + bandWidth > this.coverage.ask) {
      delete this.zones[side]; delete this.since[side]; return;
    }
    const totals = new Array<number>(11).fill(0);
    for (let i = 0; i < n; i++) {
      const offset = (Math.floor(prices[i] / bandWidth) - first) * direction;
      if (offset >= 0 && offset <= 10) totals[offset] += prices[i] * sizes[i];
    }
    const neighbours = totals.slice(1).sort((a,b) => a-b);
    const median = (neighbours[4] + neighbours[5]) / 2;
    const ratio = median > 0 ? totals[0] / median : null;
    const lower = first * bandWidth;
    if (ratio === null || ratio < 3) delete this.since[side];
    else if (this.zones[side]?.lower !== lower || this.since[side] === undefined) this.since[side] = at;
    this.zones[side] = {lower, visibleUsdt: totals[0], neighbourMedianUsdt: median, ratio,
      persistenceMs: this.since[side] !== undefined ? at - this.since[side]! : 0};
  }

  evidence(side: Side, at: number) {
    const bid = this.bids.sorted(), ask = this.asks.sorted();
    if (!this.synchronized || !bid.n || !ask.n || bid.prices[bid.n-1] >= ask.prices[0]) return null;
    return {bookSequence: this.sequence, ageAtTriggerMs: at - this.lastDepthAt,
      bestBid: bid.prices[bid.n-1], bestAsk: ask.prices[0],
      bandWidthUsdt: bandWidth, neighbourCount: 10, side, zone: this.zones[side] ?? null};
  }
}
