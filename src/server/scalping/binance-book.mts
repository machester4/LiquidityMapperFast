import { BookSide } from '../../shared/book-side.ts';
import type { normalizeBinanceDepth, normalizeBinanceDepthDelta } from '../../adapters/binance.mts';

export type Snapshot = ReturnType<typeof normalizeBinanceDepth>;
export type Delta = ReturnType<typeof normalizeBinanceDepthDelta>;
/** Sequence-checked native book. Only the snapshot establishes the outer bounds of known coverage. */
export class BinanceBook {
  readonly bids = new BookSide();
  readonly asks = new BookSide();
  sequence = 0;
  synchronized = false;
  coverage = {bid: Infinity, ask: -Infinity};
  lastDepthAt = 0;

  constructor(private readonly options: {limitToSnapshot?: boolean} = {}) {}

  snapshot(value: Snapshot) {
    this.bids.clear(); this.asks.clear();
    this.synchronized = false;
    this.apply(value, false);
    this.sequence = value.sequence;
    this.coverage = {bid: Math.min(...this.bids.keys()), ask: Math.max(...this.asks.keys())};
  }

  private apply(value: Snapshot | Delta, limitToSnapshot: boolean) {
    for (const [side, levels] of [[this.bids, value.bids], [this.asks, value.asks]] as const) {
      for (const {price, amount} of levels) {
        if (!(price > 0) || amount < 0) throw new Error('invalid_book_level');
        if (limitToSnapshot && (side === this.bids ? price < this.coverage.bid : price > this.coverage.ask)) continue;
        if (amount === 0) side.delete(price); else side.set(price, amount);
      }
    }
  }

  delta(value: Delta, at: number): boolean {
    if (!this.sequence) throw new Error('snapshot_required');
    if (value.sequence < this.sequence || (value.sequence === this.sequence && this.synchronized)) return false;
    const bridged = value.previousSequence === this.sequence ||
      (!this.synchronized && value.firstUpdate <= this.sequence && value.sequence >= this.sequence);
    if (!bridged) throw new Error('depth_sequence_gap');
    this.apply(value, this.options.limitToSnapshot === true);
    this.sequence = value.sequence;
    this.synchronized = true;
    this.lastDepthAt = at;
    return true;
  }
}
