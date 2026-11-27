import {DatabaseSync} from 'node:sqlite';
import {mkdirSync} from 'node:fs';
import {join} from 'node:path';
import {deadlineMs,isRecord,type Measurement} from './latency-probe.mts';
import type {EligibleSignal} from './signal-detector.mts';
import type {PaperEvent,Closed,Opened,Stamp} from './paper-broker.mts';
import {pilotRules} from './pilot-report.mts';
import {settle,type FundingHistory} from './paper-funding.mts';

type Row = Record<string,unknown>;
export type DecisionState = 'pending'|'approved'|'skipped'|'refused'|'error'|'late'|'expired';
function dbRow(value:unknown):Row {
  if (!isRecord(value)) throw new Error('invalid_paired_database_row');
  return value;
}
function decode(s:unknown) {
  if (typeof s!=='string') throw new Error('invalid_paired_json_column');
  return JSON.parse(s);
}
export class PairedStore {
  private readonly lock: DatabaseSync;
  private readonly db: DatabaseSync;
  readonly deadlineMs:number;
  private readonly pilot:boolean;
  constructor(directory:string, config:{deadlineMs:number;[key:string]:unknown}) {
    if (!Number.isSafeInteger(config.deadlineMs) || config.deadlineMs<=0) throw new Error('invalid_decision_deadline');
    this.deadlineMs=config.deadlineMs;
    this.pilot=config.pilot!==undefined;
    mkdirSync(directory,{recursive:true});
    // The OS releases this separate writer lock on process death. Never steal a live session.
    this.lock=new DatabaseSync(join(directory,'writer.sqlite'));
    try { this.lock.exec('BEGIN EXCLUSIVE'); }
    catch (e) { this.lock.close(); throw new Error('paired_session_already_running',{cause:e}); }
    let opened:DatabaseSync|undefined;
    try {
      this.db=opened=new DatabaseSync(join(directory,'paired.sqlite'));
      this.db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS settings (id INTEGER PRIMARY KEY, config TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS signals (
          id TEXT PRIMARY KEY, signal TEXT NOT NULL, request TEXT NOT NULL, state TEXT NOT NULL,
          deadline_wall REAL NOT NULL, response TEXT, recovered INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS legs (
          signal_id TEXT NOT NULL REFERENCES signals(id), arm TEXT NOT NULL, state TEXT NOT NULL,
          event TEXT NOT NULL, result TEXT, funding TEXT, PRIMARY KEY(signal_id,arm));`);
      if (this.pilot) this.db.exec(`CREATE TABLE IF NOT EXISTS pilot_sample (
        id INTEGER PRIMARY KEY, bounce INTEGER NOT NULL, breakout INTEGER NOT NULL, cutoff_trade TEXT, cutoff_wall REAL);
        INSERT OR IGNORE INTO pilot_sample VALUES(1,0,0,NULL,NULL);`);
      const serialized=JSON.stringify(config);
      this.db.prepare('INSERT OR IGNORE INTO settings VALUES(1,?)').run(serialized);
      const stored=dbRow(this.db.prepare('SELECT config FROM settings WHERE id=1').get()).config;
      if (stored!==serialized) {
        // Upgrade only the previous entry window. Existing signals keep their own deadline_wall.
        if (config.deadlineMs!==deadlineMs || stored!==JSON.stringify({...config,deadlineMs:500}))
          throw new Error('paired_session_configuration_changed');
        this.db.prepare('UPDATE settings SET config=? WHERE id=1').run(serialized);
      }
    } catch (error) { opened?.close(); this.lock.close(); throw error; }
  }
  transaction<T>(fn:()=>T):T {
    this.db.exec('BEGIN IMMEDIATE');
    try { const value=fn(); this.db.exec('COMMIT'); return value; }
    catch (e) { this.db.exec('ROLLBACK'); throw e; }
  }
  add(signal:EligibleSignal,body:object) {
    // Called inside the same transaction that creates the request and reference entry.
    const trade=signal.confirmations[1].id;
    if (this.pilot) {
      const cut=dbRow(this.db.prepare('SELECT cutoff_trade,cutoff_wall FROM pilot_sample WHERE id=1').get());
      if (cut.cutoff_trade!==null && (cut.cutoff_trade!==trade || cut.cutoff_wall!==signal.triggerWallMs)) return false;
    }
    const added=this.db.prepare("INSERT OR IGNORE INTO signals(id,signal,request,state,deadline_wall) VALUES(?,?,?,'pending',?)")
      .run(signal.id,JSON.stringify(signal),JSON.stringify(body),signal.triggerWallMs+this.deadlineMs).changes===1;
    if (added && this.pilot) {
      this.db.prepare('UPDATE pilot_sample SET bounce=bounce+?,breakout=breakout+? WHERE id=1')
        .run(Number(signal.strategy==='bounce'),Number(signal.strategy==='breakout'));
      this.db.prepare('UPDATE pilot_sample SET cutoff_trade=?,cutoff_wall=? WHERE id=1 AND cutoff_trade IS NULL AND bounce>=? AND breakout>=?')
        .run(trade,signal.triggerWallMs,pilotRules.minimumPerStrategy,pilotRules.minimumPerStrategy);
    }
    return added;
  }
  pilotSealed() {
    return this.pilot && dbRow(this.db.prepare('SELECT cutoff_trade FROM pilot_sample WHERE id=1').get()).cutoff_trade!==null;
  }
  record(e:PaperEvent) {
    const result=e.status==='incomplete' ? JSON.stringify({...e,netUsdt:null}) : null;
    this.db.prepare(`INSERT INTO legs VALUES(?,?,?,?,?,NULL) ON CONFLICT(signal_id,arm)
      DO UPDATE SET state=excluded.state,event=excluded.event,result=excluded.result WHERE legs.state='opened'`)
      .run(e.signalId,e.arm,e.status,JSON.stringify(e),result);
  }
  recover(at:Stamp) {
    this.transaction(()=>{
      for (const row of this.db.prepare("SELECT event FROM legs WHERE state='opened'").all().map(dbRow)) {
        const p:Opened=decode(row.event);
        this.record({...p,status:'incomplete',reason:'process_restart',at});
      }
      this.db.exec("UPDATE signals SET recovered=1 WHERE state='pending'");
      this.expireRecovered(at.wallMs);
    });
  }
  nextRecoveredDeadline() {
    const row=dbRow(this.db.prepare("SELECT MIN(deadline_wall) AS t FROM signals WHERE recovered=1 AND state='pending'").get());
    return typeof row?.t==='number' ? row.t : undefined;
  }
  expireRecovered(wall:number) {
    this.db.prepare("UPDATE signals SET state='expired' WHERE recovered=1 AND state='pending' AND deadline_wall < ?").run(wall);
  }
  expire(id:string) {
    this.db.prepare("UPDATE signals SET state='expired' WHERE id=? AND state='pending'").run(id);
  }
  resolve(id:string,state:DecisionState,measurement:Measurement,at:Stamp) {
    // A delayed response may add usage and diagnostics, but cannot reverse a trading timeout.
    return this.db.prepare(`UPDATE signals SET state=?, response=? WHERE id=? AND recovered=0 AND response IS NULL
      AND (state='pending' OR (state='expired' AND ?!='approved'))`)
      .run(state,JSON.stringify({...measurement,received:at,withinDeadline:measurement.elapsedMs<=this.deadlineMs}),id,state).changes===1;
  }
  unsettled(): Closed[] {
    return this.db.prepare("SELECT event FROM legs WHERE state='closed' AND result IS NULL").all().map(dbRow).map(r=>decode(r.event));
  }
  settled(p:Closed,history:FundingHistory[]) {
    const result=settle(p,history);
    this.db.prepare('UPDATE legs SET result=?,funding=? WHERE signal_id=? AND arm=? AND result IS NULL')
      .run(JSON.stringify(result),JSON.stringify(history),p.signalId,p.arm);
  }
  captureFunding():FundingHistory[] {
    const rows=this.db.prepare('SELECT DISTINCT funding FROM legs WHERE funding IS NOT NULL').all().map(dbRow);
    return rows.flatMap(r=>decode(r.funding));
  }
  pairs() {
    const rows=this.db.prepare(`SELECT s.*, r.event AS ref_event,r.result AS ref_result,
      b.event AS bot_event,b.result AS bot_result FROM signals s
      LEFT JOIN legs r ON r.signal_id=s.id AND r.arm='reference'
      LEFT JOIN legs b ON b.signal_id=s.id AND b.arm='decisions' ORDER BY s.rowid`).all().map(dbRow);
    const leg=(r:Row,side:string)=>r[side+'_result'] ? decode(r[side+'_result']) :
      r[side+'_event'] ? {...decode(r[side+'_event']),netUsdt:null} : null;
    return rows.map(r=>({signal:decode(r.signal) as EligibleSignal,request:decode(r.request),
      decision:r.state as DecisionState,recovered:Boolean(r.recovered),response:r.response ? decode(r.response) : null,
      reference:leg(r,'ref'),bot:leg(r,'bot') ?? (r.state==='pending' ? null : {status:'omitted',reason:r.state,netUsdt:0})}));
  }
  close() { try { this.db.close(); } finally { this.lock.close(); } }
}
