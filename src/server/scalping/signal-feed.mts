import {normalizeBinanceDepth, normalizeBinanceDepthDelta, normalizeBinanceAggTrade} from '../../adapters/binance.mts';
import {BinanceBook, type Delta} from './binance-book.mts';
import {SignalDetector, signalConfig, type EligibleSignal} from './signal-detector.mts';

export const instrument = {symbol:signalConfig.instrument, marketType:'perpetual', family:'usdm'} as const;
export type MarketRecord = {kind:'depth' | 'aggTrade' | 'snapshot' | 'reset'; wallMs:number; monoMs:number; data:unknown};

export function readRecord(raw: unknown): MarketRecord {
  if (!raw || typeof raw !== 'object' || !('kind' in raw) || !('wallMs' in raw) || !('monoMs' in raw) || !('data' in raw))
    throw new Error('invalid_capture_record');
  const {kind, wallMs, monoMs, data} = raw;
  if ((kind !== 'depth' && kind !== 'aggTrade' && kind !== 'snapshot' && kind !== 'reset') ||
      typeof wallMs !== 'number' || !Number.isFinite(wallMs) || wallMs <= 0 ||
      typeof monoMs !== 'number' || !Number.isFinite(monoMs) || monoMs < 0) throw new Error('invalid_capture_record');
  return {kind, wallMs, monoMs, data};
}

/** The same ordered reducer consumes live input and the journal; it never reads the system clock. */
export class SignalFeed {
  private book = new BinanceBook({limitToSnapshot:true});
  get executionBook() { return this.book.synchronized ? this.book : undefined; }

  private readonly tape: ReturnType<typeof normalizeBinanceAggTrade>[] = [];
  get recentTrades() { return this.tape as ReadonlyArray<(typeof this.tape)[number]>; }

  private detector = new SignalDetector();
  private buffered: Delta[] = [];
  private lastTradeId = -1;
  private lastAt = -Infinity;
  needsRecovery = false;
  readonly stats = {snapshots:0, depth:0, trades:0, syncs:0, resets:0, depthGaps:0, tradeGaps:0,
    duplicateTrades:0, duplicateDepth:0, staleBooks:0, coverageRefreshes:0, invalidBooks:0, invalidFrames:0, touches:0, bounce:0, breakout:0};

  private invalidate() {
    this.book = new BinanceBook({limitToSnapshot:true});
    this.buffered = [];
    this.tape.length = 0;
    this.detector.reset();
  }

  private updateZones(at: number) {
    try {
      this.detector.depth(this.book, at);
    } catch (error) {
      if (!(error instanceof Error)) throw error;
      if (error.message === 'neighbour_coverage_lost') this.stats.coverageRefreshes++;
      else if (error.message === 'book_coverage_lost') this.stats.invalidBooks++;
      else throw error;
      this.invalidate();
      this.needsRecovery = true;
    }
  }

  private apply(delta: Delta, at: number) {
    const wasSynced = this.book.synchronized;
    let changed: boolean;
    try {
      changed = this.book.delta(delta, at);
    } catch (error) {
      if (!(error instanceof Error) || error.message !== 'depth_sequence_gap') throw error;
      this.stats.depthGaps++;
      this.invalidate();
      this.buffered.push(delta);
      this.needsRecovery = true;
      return false;
    }
    if (!changed) this.stats.duplicateDepth++;
    if (!wasSynced && this.book.synchronized) this.stats.syncs++;
    return changed;
  }

  accept(row: MarketRecord): EligibleSignal[] {
    if (row.monoMs < this.lastAt) throw new Error('non_monotonic_capture');
    this.lastAt = row.monoMs;
    this.needsRecovery = false;
    try {
      return this.applyRecord(row);
    } catch (error) {
      // The venue adapter rejects invalid wire fields; history before the bad frame remains replayable.
      if (!(error instanceof TypeError || error instanceof RangeError)) throw error;
      this.stats.invalidFrames++;
      this.invalidate();
      this.needsRecovery = true;
      return [];
    }
  }

  private applyRecord(row: MarketRecord): EligibleSignal[] {
    const {kind, monoMs:at, wallMs, data} = row;
    if (kind === 'reset') {
      this.stats.resets++;
      this.invalidate();
      return [];
    }
    if (this.book.synchronized && at - this.book.lastDepthAt > signalConfig.maximumBookAgeMs) {
      this.stats.staleBooks++;
      this.invalidate();
      this.needsRecovery = true;
    }
    if (kind === 'snapshot') {
      const value = normalizeBinanceDepth(data, {...instrument, receivedAt:wallMs});
      if (this.book.sequence && value.sequence <= this.book.sequence) return [];
      this.stats.snapshots++;
      this.detector.reset();
      this.book.snapshot(value);
      this.needsRecovery = false;
      const buffered = this.buffered;
      this.buffered = [];
      for (const delta of buffered) {
        this.apply(delta, at);
        if (this.needsRecovery) return [];
      }
      // Before receipt of the snapshot none of the buffered changes were actionable.
      if (this.book.synchronized) this.updateZones(at);
      return [];
    }
    if (!data || typeof data !== 'object' || !('e' in data) || !('s' in data) ||
        data.s !== instrument.symbol || ('st' in data && data.st !== 1) ||
        ('ps' in data && data.ps !== instrument.symbol) || data.e !== (kind === 'depth' ? 'depthUpdate' : 'aggTrade'))
      throw new TypeError('unexpected_binance_frame');
    if (kind === 'depth') {
      this.stats.depth++;
      const delta = normalizeBinanceDepthDelta(data, {...instrument, receivedAt:wallMs});
      if (!this.book.sequence) {
        if (this.buffered.length >= 500) {
          this.invalidate();
          this.needsRecovery = true;
        }
        this.buffered.push(delta);
      } else if (this.apply(delta, at)) this.updateZones(at);
      return [];
    }
    this.stats.trades++;
    const trade = normalizeBinanceAggTrade(data, {...instrument, receivedAt:wallMs});
    const id = Number(trade.tradeId.slice(instrument.symbol.length + 1));
    if (id <= this.lastTradeId) { this.stats.duplicateTrades++; return []; }
    if (this.lastTradeId >= 0 && id !== this.lastTradeId + 1) {
      this.stats.tradeGaps++;
      this.tape.length = 0;
      this.detector.reset();
      if (this.book.synchronized) this.updateZones(at);
    }
    this.lastTradeId = id;
    if (!this.book.synchronized) return [];
    this.tape.push(trade);
    if (this.tape.length>8) this.tape.shift();
    const signals = this.detector.trade(trade, at, this.book.sequence);
    this.stats.touches = this.detector.touches;
    for (const signal of signals) this.stats[signal.strategy]++;
    return signals;
  }
}
