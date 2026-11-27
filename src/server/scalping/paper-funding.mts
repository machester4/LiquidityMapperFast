import { BINANCE_FUTURES_REST_URL } from '../../adapters/binance.mts';
import { positionId, type Closed } from './paper-broker.mts';

export interface FundingPayment {symbol:'BTCUSDT'; fundingTime:number; fundingRate:number; markPrice:number|null}
export interface FundingHistory {fromMs:number; throughMs:number; status:'verified'|'unavailable'; payments:FundingPayment[]; positionIds?:string[]}

function decimal(value: unknown) {
  if ((typeof value !== 'number' && (typeof value !== 'string' || !/^-?\d+(\.\d+)?$/.test(value))) ||
      !Number.isFinite(Number(value))) throw new TypeError('invalid_funding_number');
  return Number(value);
}
function payment(raw: unknown): FundingPayment {
  if (!raw || typeof raw !== 'object' || !('symbol' in raw) || raw.symbol !== 'BTCUSDT' ||
      !('fundingTime' in raw) || typeof raw.fundingTime !== 'number' || !Number.isSafeInteger(raw.fundingTime) ||
      raw.fundingTime <= 0 || !('fundingRate' in raw)) throw new TypeError('invalid_funding_payment');
  const mark = 'markPrice' in raw ? raw.markPrice : null;
  const markPrice = mark === null || mark === '' ? null : decimal(mark);
  if (markPrice !== null && markPrice <= 0) throw new TypeError('invalid_funding_mark');
  return {symbol:'BTCUSDT',fundingTime:raw.fundingTime,fundingRate:decimal(raw.fundingRate),markPrice};
}
function paymentList(data: unknown, start: number, end: number): FundingPayment[] {
  if (!Array.isArray(data)) throw new TypeError('invalid_funding_rows');
  const rows = data.map(payment);
  let last = start-1;
  for (const row of rows) {
    if (row.fundingTime <= last || row.fundingTime > end) throw new TypeError('invalid_funding_sequence');
    last = row.fundingTime;
  }
  return rows;
}
export function readFunding(raw: unknown): FundingHistory {
  if (!raw || typeof raw !== 'object' || !('fromMs' in raw) || !('throughMs' in raw) ||
      typeof raw.fromMs !== 'number' || typeof raw.throughMs !== 'number' || !Number.isSafeInteger(raw.fromMs) ||
      !Number.isSafeInteger(raw.throughMs) || raw.fromMs <= 0 || raw.throughMs < raw.fromMs ||
      !('status' in raw) || (raw.status !== 'verified' && raw.status !== 'unavailable') || !('payments' in raw))
    throw new TypeError('invalid_funding_history');
  const ids = 'positionIds' in raw ? raw.positionIds : undefined;
  if (ids !== undefined && (!Array.isArray(ids) || !ids.every((id:unknown)=>typeof id==='string')))
    throw new TypeError('invalid_funding_positions');
  return {fromMs:raw.fromMs, throughMs:raw.throughMs, status:raw.status, ...(ids && {positionIds:ids}),
    payments:paymentList(raw.payments,raw.fromMs,raw.throughMs)};
}

/** Query actual settlements for this symbol, including changes in the funding interval. */
export async function loadFunding(fromMs: number, throughMs: number, fetcher = fetch): Promise<FundingHistory> {
  const missing: FundingHistory = {fromMs,throughMs,status:'unavailable',payments:[]};
  const now = Date.now();
  // The venue can take a minute to publish a settlement at the UTC hour.
  const hour = Math.floor(now/3_600_000)*3_600_000;
  const knownThrough = Math.min(throughMs, now-hour < 60_000 ? hour-1 : now);
  if (knownThrough < fromMs) return missing;
  const payments: FundingPayment[] = [];
  try {
    let start = fromMs;
    while (start <= knownThrough) {
      const url = new URL('/fapi/v1/fundingRate',BINANCE_FUTURES_REST_URL);
      url.search = new URLSearchParams({symbol:'BTCUSDT',startTime:String(start),endTime:String(knownThrough),limit:'1000'}).toString();
      const response = await fetcher(url,{signal:AbortSignal.timeout(5000)});
      if (!response.ok) return missing;
      const rows = paymentList(await response.json(),start,knownThrough);
      payments.push(...rows);
      if (rows.length < 1000) break;
      start = rows[rows.length-1].fundingTime+1;
    }
    return {fromMs,throughMs:knownThrough,status:'verified',payments};
  } catch { return missing; }
}

/** A paper position is held from its entry timestamp (inclusive) until execution of its exit (exclusive). */
export function settle(p: Closed, histories: readonly FundingHistory[]) {
  const from = p.entry.wallMs, to = p.exit.wallMs;
  const feesUsdt = p.entry.feeUsdt+p.exit.feeUsdt;
  const h = histories.find(h => h.status==='verified' && h.fromMs<=from && h.throughMs>=to &&
    (!h.positionIds || h.positionIds.includes(positionId(p))));
  const payments = h?.payments.filter(row=>row.fundingTime>=from && row.fundingTime<to) ?? [];
  if (to < from || (to !== from && !h) || payments.some(row=>row.markPrice===null))
    return {...p,status:'incomplete' as const,exitReason:p.reason,reason:'funding_unavailable' as const,
      feesUsdt,fundingUsdt:null,netUsdt:null,payments};
  const sign = p.direction==='long' ? -1 : 1;
  const fundingUsdt = payments.reduce((sum,row)=>sum+sign*p.entry.btc*row.markPrice!*row.fundingRate,0);
  return {...p,feesUsdt,fundingUsdt,netUsdt:p.grossUsdt-feesUsdt+fundingUsdt,payments};
}
