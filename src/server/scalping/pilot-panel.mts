import type {PilotReport} from './pilot-report.mts';
import {isRecord} from './latency-probe.mts';

export type Dashboard=PilotReport & {source:'live'|'replay';updatedAt:number;lastMarketWallMs:number|null;running:boolean;
  deadlineMs:number;feeBps:number;market:{depth:number;trades:number;syncs:number}};
export function readDashboard(raw:unknown):Dashboard {
  if (!isRecord(raw) || !['collecting','settling','final'].includes(String(raw.phase)) ||
      !['live','replay'].includes(String(raw.source)) || !Array.isArray(raw.ledger) || !isRecord(raw.totals) ||
      !isRecord(raw.strategies) || !isRecord(raw.market) || !isRecord(raw.rules) || typeof raw.updatedAt!=='number')
    throw new Error('invalid_pilot_report');
  return raw as Dashboard;
}
const esc=(x:unknown)=>String(x).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]!));
const num=(n:number|null,d=0)=>n===null?'—':n.toLocaleString('es-UY',{minimumFractionDigits:d,maximumFractionDigits:d});
const time=(ms:number)=>new Date(ms).toLocaleString('es-UY',{timeZone:'America/Montevideo',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false});
const labels:Record<string,string>={bounce:'Rebotes',breakout:'Rupturas',long:'Largo',short:'Corto',approved:'Aprobada',skipped:'Descartada',error:'Error de API',
  expired:'Vencida',late:'Tardía',pending:'Pendiente',refused:'Negativa',omitted:'Omitida',opened:'Abierta',closed:'Cerrada',incomplete:'Incompleta'};
const style=`
*{box-sizing:border-box}body{margin:0;background:#f4f5f0;color:#172b30;font:15px "Inter","Helvetica Neue",sans-serif;font-variant-numeric:tabular-nums}
main{max-width:1150px;margin:auto;padding:32px 4vw 60px}header, .line, .switch{display:flex;align-items:center;justify-content:space-between;gap:16px}
header{padding:0 0 18px;border-bottom:1px solid #bdc9c3;font-family:"IBM Plex Mono",Menlo,monospace;font-size:12px}.brand{font-weight:700;letter-spacing:.06em}.lamp{display:inline-block;width:8px;height:8px;border-radius:50%;background:#b9722e;margin-right:7px}.on{background:#117b66}
h1{font:600 clamp(34px,5.4vw,68px)/1.06 "Barlow Semi Condensed","Arial Narrow",sans-serif;letter-spacing:-.035em;margin:26px 0 7px}
p{line-height:1.5}h2{font-size:20px;letter-spacing:-.025em;margin:0 0 15px}.sub,small,footer{color:#4b6265}.sub{margin:0 0 23px}
.track{display:grid;grid-template-columns:repeat(2,1fr);border:1px solid #263d42;background:#173039;color:#f6f8ee}
.track>div{padding:18px 22px}.track>div+div{border-left:1px solid #48616a}.track strong{font:600 34px "Barlow Semi Condensed","Arial Narrow",sans-serif}.track small{color:#c2d5d7}.rail{height:7px;background:#38525b;margin-top:12px}.rail i{display:block;height:100%;background:#67dab4}.purple i{background:#c7b8fb}
section{margin-top:26px}.tiles{display:grid;grid-template-columns:repeat(4,1fr);border-bottom:1px solid #b7c6c0;gap:12px;padding:0 0 18px}.tiles strong{display:block;font-size:23px;margin:5px 0}.tiles small{font-size:12px}
.surface{background:#fff;border:1px solid #c4d0ca;padding:20px}.scroll{overflow-x:auto}table{width:100%;border-collapse:collapse;font-size:13px}td,th{text-align:right;white-space:nowrap;padding:9px 10px;border-bottom:1px solid #e0e7e2}thead th{font-weight:600;color:#4b6265;background:#f4f7f3}th:first-child,td:first-child{text-align:left}tbody th{font-weight:500}tr:last-child td,tr:last-child th{border-bottom:0}.sectionhead{padding:11px 10px;text-align:left;background:#e8eeea;color:#214049;font-weight:bold}
a{color:#12584e;text-underline-offset:3px}a:focus-visible{outline:3px solid #8b61ab;outline-offset:2px}.switch{justify-content:flex-start;flex-wrap:wrap;gap:4px}.switch a{padding:7px 11px;text-decoration:none;border:1px solid #c4d0ca;border-radius:3px;font-size:13px}.switch a[aria-current=true]{background:#173039;color:white;border-color:#173039}footer{font-size:12px;line-height:1.6;border-top:1px solid #bdc9c3;margin-top:22px;padding-top:16px}.note{font-size:12px;color:#4b6265;margin-bottom:0}.empty{padding:22px 0;color:#4b6265}.pager{display:flex;gap:15px;margin-top:10px}
@media(max-width:700px){main{padding:16px 12px 32px}.surface{padding:13px}.tiles{grid-template-columns:1fr 1fr}.track>div{padding:13px}.line{align-items:flex-start;flex-direction:column}.switch{gap:3px}td,th{padding:8px 7px}}
`;
export function renderPanel(r:Dashboard,filter:string,page:number) {
  const strategies=r.strategies, totals=r.totals;
  const status=r.phase==='final'?'Evaluación cerrada':r.phase==='settling'?'Esperando cierres':'Recolectando señales';
  const fresh=r.running && Date.now()-r.updatedAt<35000;
  const connected=fresh && r.lastMarketWallMs!==null && Date.now()-r.lastMarketWallMs<20000;
  const health=r.source==='replay'?'Reproducción controlada':r.phase==='final'?'Piloto finalizado':connected?'Binance conectado':fresh?'Esperando mercado':'Sin actualización reciente';
  const pct=(n:number,total:number)=>total ? num(n/total*100,1)+' %':'—';
  const ms=(n:number|null)=>n===null?'—':num(n,0)+' ms';
  const arm=(s:typeof totals,side:'reference'|'bot')=>s[side];
  type Stats=typeof totals;
  const row=(name:string,fn:(x:Stats)=>string)=>'<tr><th>'+name+'</th><td>'+fn(strategies.bounce)+'</td><td>'+fn(strategies.breakout)+'</td></tr>';
  const group=(title:string)=>'<tr><th class="sectionhead" colspan="3">'+title+'</th></tr>';
  const comparison=['reference','bot'].map(k=>{
    const side=k==='reference'?'reference':'bot',a=(s:Stats)=>arm(s,side);
    return group(side==='reference'?'Referencia inmediata':'Entrada con Decisions')+
      row('Neto por señal elegible · USDT',s=>num(a(s).perEligible,4))+row('Neto conocido · USDT',s=>num(a(s).knownNetUsdt,4))+
      row('Comisiones de ejecución · USDT',s=>num(a(s).feesUsdt,4))+row('Funding conocido · USDT',s=>num(a(s).knownFundingUsdt,4))+
      row('Cerradas / omitidas / incompletas / pendientes',s=>[a(s).closed,a(s).omitted,a(s).incomplete,a(s).pending].join(' / '))+
      row('Posiciones abiertas / pico simultáneo',s=>a(s).open+' / '+a(s).peak);
  }).join('')+group('Comparación y servicio')+row('Ventaja por señal tras coste de API · USDT',s=>num(s.afterApiPerEligible,6))+
    row('Pares con ambos netos conocidos',s=>num(s.matched))+
    row('Diferencia en pares conocidos · USDT',s=>num(s.matchedDelta,4))+
    row('Respuestas HTTP completas en plazo',s=>pct(s.timelyReplies,s.eligible))+
    row('Decisiones válidas en plazo',s=>pct(s.timelyChoices,s.eligible))+
    row('Latencia p50 / p95',s=>ms(s.p50)+' / '+ms(s.p95))+
    row('Coste de API conocido · USD',s=>num(s.knownCostUsd,6))+row('Consultas con coste desconocido',s=>num(s.unknownCosts))+
    row('Aprobadas / descartadas',s=>s.decisions.approved+' / '+s.decisions.skipped)+
    row('Tardías / vencidas / negativas / errores',s=>[s.decisions.late,s.decisions.expired,s.decisions.refused,s.decisions.error].join(' / '));
  const filtered=r.ledger.filter(x=>filter==='all'||x.strategy===filter).reverse();
  const pages=Math.max(1,Math.ceil(filtered.length/25)),current=Math.min(pages,page);
  const list=filtered.slice((current-1)*25,current*25);
  const net=(leg:typeof list[number]['bot'])=>leg.net===null?esc(leg.status==='closed'?'Liquidando':labels[leg.status]??leg.status):num(leg.net,4)+(leg.status==='omitted'?' · omitida':'');
  const links=['all','bounce','breakout'].map(k=>'<a aria-current="'+(filter===k)+'" href="?strategy='+k+'">'+(labels[k]??'Todas')+'</a>').join('');
  return `<!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="10"><title>Piloto BTCUSDT · LiquidityMapper</title><style>${style}</style></head>
<body><main><header><span class="brand">LiquidityMapper / BTCUSDT</span><span><i class="lamp ${connected?'on':''}"></i>${health}</span></header>
<h1>Piloto de scalping</h1><p class="sub">Binance USDⓈ-M · Operaciones simuladas · ${status}</p>
<div class="track">${(['bounce','breakout'] as const).map(k=>`<div><div class="line"><b>${labels[k]}</b><span><strong>${num(strategies[k].eligible)}</strong> <small>/ 100</small></span></div><div class="rail ${k==='breakout'?'purple':''}"><i style="width:${Math.min(100,strategies[k].eligible)}%"></i></div></div>`).join('')}</div>
<section class="tiles"><div><small>Señales elegibles</small><strong>${num(totals.eligible)}</strong></div><div><small>Decisiones válidas en plazo</small><strong>${pct(totals.timelyChoices,totals.eligible)}</strong></div><div><small>Latencia p95</small><strong>${ms(totals.p95)}</strong></div><div><small>Coste conocido de API</small><strong>${num(totals.knownCostUsd,6)} <small>USD</small></strong></div></section>
<section class="surface"><div class="line"><h2>Registro de señales</h2><nav class="switch" aria-label="Filtrar por estrategia">${links}</nav></div>
${list.length?`<div class="scroll"><table><thead><tr><th>Hora UY</th><th>Estrategia</th><th>Dirección</th><th>Decisión</th><th>Latencia</th><th>Ref. · USDT</th><th>Bot · USDT</th></tr></thead><tbody>${list.map(x=>`<tr title="${esc(x.id)}"><td>${time(x.time)}</td><td>${esc(labels[x.strategy])}</td><td>${esc(labels[x.direction])}</td><td>${esc(labels[x.decision])}</td><td>${ms(x.latencyMs)}</td><td>${net(x.reference)}</td><td>${net(x.bot)}</td></tr>`).join('')}</tbody></table></div>`:'<div class="empty">Esperando la primera señal elegible de esta selección.</div>'}
${pages>1?`<nav class="pager">${current>1?'<a href="?strategy='+filter+'&page='+(current-1)+'">Más recientes</a>':''}<span>${current} / ${pages}</span>${current<pages?'<a href="?strategy='+filter+'&page='+(current+1)+'">Anteriores</a>':''}</nav>`:''}</section>
<section class="surface"><h2>Resultados por estrategia</h2><div class="scroll"><table><thead><tr><th>Medida</th><th>Rebotes</th><th>Rupturas</th></tr></thead><tbody>${comparison}</tbody></table></div><p class="note">El neto por señal requiere un resultado conocido para cada señal elegible. El coste se estima con el uso comunicado por la API. Para la ventaja tras coste se usa 1 USD = 1 USDT.</p></section>
<footer>Actualizado ${time(r.updatedAt)} · Plazo ${num(r.deadlineMs)} ms · Taker ${num(r.feeBps,1)} pb por tramo · Datos de esta conexión: ${num(r.market.depth)} mensajes de profundidad y ${num(r.market.trades)} operaciones agregadas. ${r.cutoff?'Corte de muestra '+time(r.cutoff.wallMs)+'.':''} <a href="/report.json">Descargar informe JSON</a></footer></main></body></html>`;
}
