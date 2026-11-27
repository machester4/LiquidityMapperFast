import {SignalFeed,type MarketRecord} from './signal-feed.mts';
import {signalConfig,type EligibleSignal} from './signal-detector.mts';
import {PaperBroker,paperRules,positionId,type Stamp} from './paper-broker.mts';
import {applyPaperMarket} from './paper-session.mts';
import {PairedStore,type DecisionState} from './paired-store.mts';
import {decisionBody,deadlineMs,model,question,type Measurement} from './latency-probe.mts';
import {loadFunding,type FundingHistory} from './paper-funding.mts';

export function pairedConfig(feeBps:number,entryDeadlineMs=deadlineMs) {
  return {version:'paired-v1',signalConfig,paperRules,feeBps,model,question,deadlineMs:entryDeadlineMs};
}
export type Opportunity={signal:EligibleSignal;body:ReturnType<typeof decisionBody>};

function freezeOpportunity(signal:EligibleSignal,feed:SignalFeed,feeBps:number):Opportunity {
  const book=feed.executionBook!;
  const bids=book.bids.sorted(), asks=book.asks.sorted();
  const body=decisionBody({instrument:'BTCUSDT',market:'Binance USD-M perpetual',signal,
    ratioAtTouch:signal.visibleUsdtAtTouch/signal.medianUsdtAtTouch,
    book:{sequence:book.sequence,ageMs:signal.triggerMonoMs-book.lastDepthAt,
      bestBid:bids.prices[bids.n-1],bestBidBtc:bids.sizes[bids.n-1],bestAsk:asks.prices[0],bestAskBtc:asks.sizes[0]},
    scenario:{nominalUsdt:paperRules.nominalUsdt,targetBps:paperRules.targetBps,stopBps:paperRules.stopBps,
      maximumMs:paperRules.lifetimeMs,takerFeeBps:feeBps},
    recentTrades:feed.recentTrades.map(t=>({id:t.tradeId,time:t.sourceTimestamp,price:t.price,amount:t.amount,side:t.side}))});
  return {signal,body};
}
function classify(m:Measurement):DecisionState {
  if (m.outcome==='refusal') return 'refused';
  if (m.outcome!=='on_time' && m.outcome!=='late') return 'error';
  if (m.outcome==='late') return 'late';
  return m.choice==='entrar' ? 'approved' : m.choice==='pasar' ? 'skipped' : 'error';
}

/** Market callbacks and validated responses share a single synchronous transaction order.
 * No transaction spans network I/O, and no request is dispatched until the reference is committed. */
export class PairedSession {
  readonly feed=new SignalFeed();
  readonly broker:PaperBroker;
  private pending=new Map<string,{signal:EligibleSignal;generation:number;expired:boolean}>();
  private generation=0;
  private resumedDeadline:number|undefined;

  constructor(readonly store:PairedStore,private readonly feeBps:number,started:Stamp) {
    this.broker=new PaperBroker(feeBps,e=>store.record(e));
    store.recover(started);
    this.resumedDeadline=store.nextRecoveredDeadline();
  }
  private expire(at:Stamp) {
    for (const [id,p] of this.pending) if (!p.expired && at.monoMs-p.signal.triggerMonoMs>this.store.deadlineMs) {
      this.store.expire(id); p.expired=true;
    }
    if (this.resumedDeadline!==undefined && at.wallMs>this.resumedDeadline) {
      this.store.expireRecovered(at.wallMs);
      this.resumedDeadline=this.store.nextRecoveredDeadline();
    }
  }
  private clocks(at:Stamp) {
    this.broker.advance(at.monoMs,this.feed.executionBook);
    this.expire(at);
  }
  tick(at:Stamp) { this.store.transaction(()=>this.clocks(at)); }
  wake(at:Stamp) {
    let target=this.broker.nextWake(this.feed.executionBook) ?? Infinity;
    for (const p of this.pending.values()) if (!p.expired) target=Math.min(target,p.signal.triggerMonoMs+this.store.deadlineMs+1);
    if (this.resumedDeadline!==undefined) target=Math.min(target,at.monoMs+Math.max(1,this.resumedDeadline-at.wallMs+1));
    return target;
  }
  market(row:MarketRecord):Opportunity[] {
    return this.store.transaction(()=>{
      const at={monoMs:row.monoMs,wallMs:row.wallMs};
      this.expire(at);
      const prev=this.feed.executionBook, snapshots=this.feed.stats.snapshots;
      const signals=applyPaperMarket(this.feed,row,this.broker);
      if (prev!==this.feed.executionBook || snapshots!==this.feed.stats.snapshots) this.generation++;
      const work:Opportunity[]=[];
      for (const signal of signals) {
        const op=freezeOpportunity(signal,this.feed,this.feeBps);
        if (!this.store.add(signal,op.body)) continue;
        this.broker.enter({signalId:signal.id,arm:'reference',strategy:signal.strategy,direction:signal.direction},at,this.feed.executionBook);
        this.pending.set(signal.id,{signal,generation:this.generation,expired:false});
        work.push(op);
      }
      return work;
    });
  }
  reply(id:string,m:Measurement,at:Stamp) {
    const p=this.pending.get(id);
    if (!p) return;
    const elapsed=at.monoMs-p.signal.triggerMonoMs;
    if (!Number.isFinite(elapsed) || elapsed<0) throw new Error('invalid_decision_clock');
    const measured={...m,elapsedMs:elapsed};
    if (m.outcome==='on_time' || m.outcome==='late')
      measured.outcome=elapsed<=this.store.deadlineMs ? 'on_time' : 'late';
    const state=classify(measured);
    this.store.transaction(()=>{
      this.clocks(at);
      if (!this.store.resolve(id,state,measured,at)) return;
      if (state==='approved') {
        const book=p.generation===this.generation ? this.feed.executionBook : undefined;
        this.broker.enter({signalId:id,arm:'decisions',strategy:p.signal.strategy,direction:p.signal.direction},at,book);
      }
    });
    this.pending.delete(id);
  }
  stop(at:Stamp) {
    this.store.transaction(()=>{
      this.clocks(at);
      this.broker.interrupt(at,'capture_end');
      this.generation++;
    });
  }
  /** Flush completed fills together, preserving unfinished settlements across process restarts. */
  async fund(fixed?:FundingHistory[]) {
    const rows=this.store.unsettled();
    if (!rows.length) return;
    let history=fixed;
    if (!history) {
      let from=Infinity,to=-Infinity;
      for (const p of rows) if (p.exit.wallMs>p.entry.wallMs) {
        from=Math.min(from,p.entry.wallMs); to=Math.max(to,p.exit.wallMs);
      }
      history=from<=to ? [await loadFunding(from,to)] : [];
      if (history.length) history[0].positionIds=rows.map(positionId);
    }
    const evidence=history;
    this.store.transaction(()=>{for (const p of rows) this.store.settled(p,evidence);});
  }
}
