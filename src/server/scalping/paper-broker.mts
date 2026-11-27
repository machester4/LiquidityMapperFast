import type { BinanceBook } from './binance-book.mts';
import { signalConfig, type EligibleSignal } from './signal-detector.mts';

export const paperRules = Object.freeze({version:'btc-usdm-paper-v1', nominalUsdt:1000, targetBps:30,
  stopBps:15, lifetimeMs:180_000, defaultTakerFeeBps:5, maximumBookAgeMs:signalConfig.maximumBookAgeMs});
export type Stamp = {monoMs:number; wallMs:number};
export type EntryRequest = Pick<EligibleSignal,'strategy'|'direction'> & {signalId:string; arm:'reference'|'decisions'};
type Book = Pick<BinanceBook,'asks'|'bids'|'sequence'|'lastDepthAt'|'synchronized'>;
type Lot = {price:number; btc:number};
export type Fill = Stamp & {bookSequence:number; btc:number; usdt:number; average:number; feeUsdt:number; levels:Lot[]};
type Position = EntryRequest & {entry:Fill; deadlineMs:number};
export type Opened = Position & {status:'opened'};
export type Closed = Position & {status:'closed'; exit:Fill; reason:'target'|'stop'|'timeout'; grossUsdt:number};
export type Incomplete = EntryRequest & {status:'incomplete'; at:Stamp; entry?:Fill; reason:
  'process_restart'|'book_unavailable'|'entry_depth'|'exit_depth'|'book_gap'|'book_stale'|'capture_end'};
export type Terminal = Closed | Incomplete;
export type PaperEvent = Opened | Terminal;

/** Walk public prices best first, using quote notional at entry and the exact filled BTC at exit.
 * Paper positions are independent counterfactuals and never mutate the observed book. */
function sweep(book: Book, buy: boolean, amount: number, unit: 'usdt'|'btc', feeBps: number, at: Stamp): Fill | undefined {
  const {prices,sizes,n} = (buy ? book.asks : book.bids).sorted();
  const levels: Lot[] = [];
  let left = amount, btc = 0, usdt = 0;
  for (let k = 0; k < n && left > 0; k++) {
    const i = buy ? k : n-1-k;
    const price = prices[i];
    const available = unit === 'btc' ? sizes[i] : sizes[i]*price;
    const used = Math.min(left, available);
    const quantity = unit === 'btc' ? used : used/price;
    btc += quantity;
    usdt += unit === 'usdt' ? used : quantity*price;
    levels.push({price,btc:quantity});
    left -= used;
  }
  if (!btc || left > amount*Number.EPSILON*8) return;
  return {...at, bookSequence:book.sequence, btc, usdt, average:usdt/btc, feeUsdt:usdt*feeBps/10_000, levels};
}
export function positionId(request: EntryRequest) { return request.arm+'/'+request.signalId; }
function atMono(entry: Stamp, monoMs: number): Stamp {
  return {monoMs,wallMs:entry.wallMs + Math.round(monoMs-entry.monoMs)};
}

export class PaperBroker {
  private readonly positions = new Map<string,Position>();
  private readonly seen = new Set<string>();
  constructor(readonly feeBps: number, private readonly record: (event:PaperEvent)=>void) {
    if (!Number.isFinite(feeBps) || feeBps < 0 || feeBps >= 10_000) throw new RangeError('invalid_taker_fee_bps');
  }

  enter(request: EntryRequest, at: Stamp, book?: Book) {
    const id = positionId(request);
    if (this.seen.has(id)) return;
    this.seen.add(id);
    if (!book?.synchronized || at.monoMs < book.lastDepthAt || at.monoMs-book.lastDepthAt > paperRules.maximumBookAgeMs) {
      this.record({...request,status:'incomplete',at,reason:'book_unavailable'});
      return;
    }
    const entry = sweep(book,request.direction==='long',paperRules.nominalUsdt,'usdt',this.feeBps,at);
    if (!entry) { this.record({...request,status:'incomplete',at,reason:'entry_depth'}); return; }
    const position = {...request,entry,deadlineMs:at.monoMs+paperRules.lifetimeMs};
    this.positions.set(id,position);
    this.record({...position,status:'opened'});
    this.quote(position,book,at,false);
  }

  private quote(p: Position, book: Book, at: Stamp, timeout: boolean) {
    const exit = sweep(book,p.direction==='short',p.entry.btc,'btc',this.feeBps,at);
    if (!exit) { this.incomplete(p,at,'exit_depth'); return; }
    const grossUsdt = (p.direction==='long' ? 1 : -1)*(exit.usdt-p.entry.usdt);
    const changeBps = grossUsdt/p.entry.usdt*10_000;
    // Resolve exact decimal boundaries despite native double arithmetic on the BTC fill.
    const epsilon = 1e-9;
    const reason = timeout ? 'timeout' : changeBps >= paperRules.targetBps-epsilon ? 'target' :
      changeBps <= -paperRules.stopBps+epsilon ? 'stop' : undefined;
    if (!reason) return;
    this.positions.delete(positionId(p));
    this.record({...p,status:'closed',reason,exit,grossUsdt});
  }

  private incomplete(p: Position, at: Stamp, reason: Incomplete['reason']) {
    this.positions.delete(positionId(p));
    this.record({...p,status:'incomplete',at,reason});
  }
  /** Before applying a new frame, run timers on the book known at the scheduled instant. */
  advance(now: number, book?: Book) {
    for (const p of this.positions.values()) {
      if (!book?.synchronized) { this.incomplete(p,atMono(p.entry,now),'book_gap'); continue; }
      const freshUntil = book.lastDepthAt+paperRules.maximumBookAgeMs;
      if (p.deadlineMs <= now && p.deadlineMs <= freshUntil) {
        this.quote(p,book,atMono(p.entry,p.deadlineMs),true);
      } else if (now > freshUntil) this.incomplete(p,atMono(p.entry,freshUntil),'book_stale');
    }
  }

  nextWake(book?: Book): number | undefined {
    if (!this.positions.size || !book) return;
    let at = book.lastDepthAt+paperRules.maximumBookAgeMs+1;
    for (const p of this.positions.values()) at = Math.min(at,p.deadlineMs);
    return at;
  }
  bookChanged(at: Stamp, book?: Book) {
    if (!book?.synchronized) { this.interrupt(at,'book_gap'); return; }
    for (const p of this.positions.values()) this.quote(p,book,at,false);
  }
  interrupt(at: Stamp, reason: 'book_gap'|'capture_end') {
    for (const p of this.positions.values()) this.incomplete(p,at,reason);
  }
}
