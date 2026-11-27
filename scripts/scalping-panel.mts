import {createServer} from 'node:http';
import {readFile} from 'node:fs/promises';
import {resolve,join} from 'node:path';
import {parseArgs} from 'node:util';
import {readDashboard,renderPanel} from '../src/server/scalping/pilot-panel.mts';

const {values}=parseArgs({options:{session:{type:'string',default:'Research_Results/scalping-pilot/live'},port:{type:'string',default:'8795'}}});
const port=Number(values.port);
if (!Number.isInteger(port) || port<1 || port>65535) throw new Error('invalid panel port');
const file=join(resolve(values.session),'pilot.json');
const server=createServer(async(req,res)=>{
  res.setHeader('Cache-Control','no-store');res.setHeader('X-Content-Type-Options','nosniff');
  res.setHeader('Content-Security-Policy',"default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'");
  let url:URL;
  try { url=new URL(req.url??'/','http://localhost'); } catch { res.writeHead(400).end();return; }
  if (req.method!=='GET' || !['/','/report.json'].includes(url.pathname)) {res.writeHead(404).end();return;}
  try {
    const data=await readFile(file,'utf8'),report=readDashboard(JSON.parse(data));
    if (url.pathname==='/report.json') {res.writeHead(200,{'Content-Type':'application/json; charset=utf-8'}).end(data);return;}
    const f=url.searchParams.get('strategy')??'all',p=Number(url.searchParams.get('page'));
    const html=renderPanel(report,['bounce','breakout'].includes(f)?f:'all',Number.isSafeInteger(p)&&p>0?p:1);
    res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'}).end(html);
  } catch {res.writeHead(503,{'Content-Type':'text/plain; charset=utf-8','Refresh':'5'}).end('Esperando el informe del piloto.');}
});
server.listen(port,'127.0.0.1',()=>console.log('http://127.0.0.1:'+port));
