import { BinanceBook, type Snapshot, type Delta } from './binance-book.mts';

type Side = 'bid' | 'ask';
const bandWidth = 10;
interface Band {lower: number; visibleUsdt: number; neighbourMedianUsdt: number; ratio: number | null; persistenceMs: number}

/** Finite benchmark sessions fail closed on a sequence gap. A new run takes a fresh snapshot. */
export class ProbeBook extends BinanceBook {
  private zones: Partial<Record<Side, Band>> = {};
  private since: Partial<Record<Side, number>> = {};

  override snapshot(value: Snapshot) {
    super.snapshot(value);
    this.zones = {}; this.since = {};
  }

  override delta(value: Delta, at: number) {
    if (!super.delta(value, at)) return false;
    for (const side of ['bid', 'ask'] as const) this.sampleBand(side, at);
    return true;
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
