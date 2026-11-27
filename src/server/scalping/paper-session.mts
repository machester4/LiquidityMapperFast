import {appendFileSync, readFileSync, writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {PaperBroker, positionId, type PaperEvent, type Stamp, type Terminal} from './paper-broker.mts';
import {loadFunding, readFunding, settle, type FundingHistory} from './paper-funding.mts';
import type {SignalFeed, MarketRecord} from './signal-feed.mts';
import type {EligibleSignal} from './signal-detector.mts';

/** Apply a venue frame once and price existing positions before exposing new signals. */
export function applyPaperMarket(feed: SignalFeed, row: MarketRecord, broker: PaperBroker) {
  const at: Stamp = {monoMs:row.monoMs,wallMs:row.wallMs};
  const prev = feed.executionBook;
  const sequence = prev?.sequence;
  broker.advance(at.monoMs,prev);
  const signals = feed.accept(row);
  const book = feed.executionBook;
  if (prev && (prev!==book || (row.kind==='snapshot' && sequence!==book?.sequence)))
    broker.interrupt(at,'book_gap');
  if (book && book.sequence!==sequence) broker.bookChanged(at,book);
  return signals;
}

const strategyTotals = () => ({opened:0,closed:0,incomplete:0,netUsdt:0});

/** Journal the execution immediately. Settle completed fills in the background in live mode. */
export class PaperSession {
  readonly broker: PaperBroker;
  readonly summary = {bounce:strategyTotals(),breakout:strategyTotals()};
  private readonly fixedHistory?: FundingHistory[];
  private pending: Terminal[] = [];
  private flushing?: Promise<void>;
  private failure?: unknown;

  constructor(private readonly dir: string, feeBps: number, fundingFile?: string) {
    if (fundingFile) this.fixedHistory = readFileSync(fundingFile,'utf8').split(/\r?\n/)
      .filter(line=>line.trim()).map(line=>readFunding(JSON.parse(line)));
    for (const file of ['execution','results','funding']) writeFileSync(join(dir,file+'.jsonl'),'',{mode:0o600});
    for (const h of this.fixedHistory ?? []) this.write('funding',h);
    this.broker = new PaperBroker(feeBps,event => this.record(event));
  }

  private write(name: string, data: unknown) {
    appendFileSync(join(this.dir,name+'.jsonl'),JSON.stringify(data)+'\n');
  }
  private record(event: PaperEvent) {
    this.write('execution',event);
    if (event.status==='opened') this.summary[event.strategy].opened++;
    else this.pending.push(event);
  }
  apply(feed: SignalFeed, row: MarketRecord): EligibleSignal[] {
    if (this.failure) throw this.failure;
    const at: Stamp = {monoMs:row.monoMs,wallMs:row.wallMs};
    const signals = applyPaperMarket(feed,row,this.broker);
    const book = feed.executionBook;
    for (const {id:signalId,strategy,direction} of signals)
      this.broker.enter({signalId,strategy,direction,arm:'reference'},at,book);
    return signals;
  }
  get buffered() { return this.pending.length; }

  private async saveBatch(rows: Terminal[]) {
    let histories = this.fixedHistory;
    if (histories===undefined) {
      let from = Infinity, to = -Infinity;
      for (const row of rows) if (row.status==='closed' && row.exit.wallMs>row.entry.wallMs) {
        from = Math.min(from,row.entry.wallMs);
        to = Math.max(to,row.exit.wallMs);
      }
      histories = [];
      if (from <= to) {
        const h = await loadFunding(from,to);
        h.positionIds=rows.filter(row=>row.status==='closed').map(positionId);
        this.write('funding',h);
        histories.push(h);
      }
    }
    for (const row of rows) {
      const result = row.status === 'closed' ? settle(row,histories) : {...row,netUsdt:null};
      this.write('results',result);
      const totals = this.summary[row.strategy];
      if (result.status==='closed') { totals.closed++; totals.netUsdt += result.netUsdt; }
      else totals.incomplete++;
    }
  }
  flush(waitForPublication = false): Promise<void> {
    if (this.failure) return Promise.reject(this.failure);
    if (this.flushing) return this.flushing;
    if (!this.pending.length) return Promise.resolve();
    // Defer recent live settlements until the venue has had time to publish that hour.
    if (waitForPublication && !this.fixedHistory) {
      const now = Date.now(), hour = Math.floor(now/3_600_000)*3_600_000;
      if (now-hour < 60_000 && this.pending.some(p=>p.status==='closed' && p.exit.wallMs>=hour))
        return Promise.resolve();
    }
    const rows = this.pending;
    this.pending = [];
    this.flushing = this.saveBatch(rows).catch((e:unknown)=>{ this.failure=e; throw e; })
      .finally(()=>{ this.flushing=undefined; });
    return this.flushing;
  }
  async finish(at: Stamp, feed: SignalFeed) {
    this.broker.advance(at.monoMs,feed.executionBook);
    this.broker.interrupt(at,'capture_end');
    await this.flush();
    await this.flush(); // a live batch can have been in flight while the final events arrived
  }
}
