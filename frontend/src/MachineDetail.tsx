import {Period,buckets,usePeriod} from './Period'
import { useEffect, useMemo, useState } from 'react';
import { Area, AreaChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import { ArrowLeft, RotateCw } from 'lucide-react';

type Reading = {
 machine_id:string; tenant_id?:string; factory_id:string; gateway_id?:string;
 timestamp:string; source:string; quality:string; values:Record<string,unknown>; message_id?:string;
};
type Alarm = {id:string;machine_id:string;tenant_id:string;factory_id:string;title:string;alarm_code:string;status:string;severity:string;timestamp:string;ended_at?:string|null};
type Result<T> = {status:'loading'|'ready'|'error'; rows:T[]};
const isNumber=(v:unknown):v is number=>typeof v==='number'&&Number.isFinite(v);
const fmt=(v:unknown)=>isNumber(v)?v.toLocaleString('tr-TR',{minimumFractionDigits:1,maximumFractionDigits:1}):'—';
const dateLabel=(v:number|string)=>new Date(v).toLocaleString('tr-TR',{timeZone:'Europe/Istanbul',day:'2-digit',month:'2-digit',year:'numeric',hour:'2-digit',minute:'2-digit',second:'2-digit'});
const windows=[{minutes:15,label:'Son 15 dakika'},{minutes:60,label:'Son 1 saat'},{minutes:360,label:'Son 6 saat'},{minutes:1440,label:'Son 24 saat'}];
export function MachineDetail({machine,token,name,factoryName,fresh,onBack}:{machine:Reading;token:string;name:string;factoryName:string;fresh:boolean;onBack:()=>void}){
 const [window,setWindow]=useState(()=>({minutes:15,end:Date.now()}));
 const [telemetry,setTelemetry]=useState<Result<Reading>>({status:'loading',rows:[]});
 const [alarms,setAlarms]=useState<Result<Alarm>>({status:'loading',rows:[]});
 const start=window.end-window.minutes*60000;
 useEffect(()=>{
  const controller=new AbortController();let active=true;
  setTelemetry({status:'loading',rows:[]});setAlarms({status:'loading',rows:[]});
  const q=new URLSearchParams({machine_id:machine.machine_id,start_at:new Date(start).toISOString(),end_at:new Date(window.end).toISOString()});
  const opts={headers:{Authorization:`Bearer ${token}`},signal:controller.signal};
  const inScope=(r:{machine_id:string;tenant_id?:string;factory_id:string})=>r.machine_id===machine.machine_id&&r.tenant_id===machine.tenant_id&&r.factory_id===machine.factory_id;
  void (async()=>{try{
   const r=await fetch('/api/telemetry/history?'+q+'&limit=5000',opts);if(!r.ok)throw Error();
   const rows:Reading[]=await r.json();if(!Array.isArray(rows))throw Error();
   if(active)setTelemetry({status:'ready',rows:rows.filter(x=>inScope(x)&&Date.parse(x.timestamp)>=start&&Date.parse(x.timestamp)<=window.end)});
  }catch{if(active)setTelemetry({status:'error',rows:[]})}})();
  void (async()=>{try{
   const r=await fetch('/api/alarms?'+q,opts);if(!r.ok)throw Error();
   const rows:Alarm[]=await r.json();if(!Array.isArray(rows))throw Error();
   if(active)setAlarms({status:'ready',rows:rows.filter(inScope)});
  }catch{if(active)setAlarms({status:'error',rows:[]})}})();
  return()=>{active=false;controller.abort()};
 },[machine.machine_id,machine.tenant_id,machine.factory_id,token,start,window.end]);
 const samples=useMemo(()=>telemetry.rows.filter(r=>r.quality==='GOOD'&&isNumber(r.values?.temperature_actual)).map(r=>r.values.temperature_actual as number),[telemetry.rows]);
 const [period,setPeriod]=usePeriod();
 const chart=useMemo(()=>{
  const rows=[...telemetry.rows].sort((a,b)=>Date.parse(a.timestamp)-Date.parse(b.timestamp));
  const result:{time:number;actual:number|null;target:number|null}[]=[];
  for(const r of rows){
   const time=Date.parse(r.timestamp);const last=result[result.length-1];
   if(last&&time-last.time>15000)result.push({time:last.time+1,actual:null,target:null});
   result.push({time,actual:r.quality==='GOOD'&&isNumber(r.values?.temperature_actual)?r.values.temperature_actual:null,target:r.quality==='GOOD'&&isNumber(r.values?.temperature_target)?r.values.temperature_target:null});
  }return buckets(result,period);
 },[telemetry.rows,period]);
 const currentGood=machine.quality==='GOOD'&&Number.isFinite(Date.parse(machine.timestamp));
 const refresh=(minutes:number)=>{setTelemetry({status:'loading',rows:[]});setAlarms({status:'loading',rows:[]});setWindow({minutes,end:Date.now()})};
 return <div className="detail-view">
  <button className="button button-quiet detail-back" onClick={onBack}><ArrowLeft size={16}/> Genel bakışa dön</button>
  <header className="detail-heading"><div><span className="scope-kicker">MAKİNE DETAYI · SALT OKUNUR</span><h1>{name}</h1><p>{factoryName} · {machine.machine_id}</p></div><span className={`status-pill ${fresh?'pill-green':'pill-red'}`}>{fresh?'GÜNCEL':'GÜNCEL / GEÇERLİ VERİ YOK'}</span></header>
  <div className="detail-kpis">
   <div className="panel"><span>{fresh?'Ölçülen sıcaklık':'Son ölçülen sıcaklık'}</span><strong>{fmt(currentGood?machine.values.temperature_actual:null)} °C</strong></div>
   <div className="panel"><span>Hedef sıcaklık</span><strong>{fmt(currentGood?machine.values.temperature_target:null)} °C</strong></div>
   <div className="panel"><span>Brülör</span><strong>{fresh?machine.values.burner_active===true?'Aktif':machine.values.burner_active===false?'Kapalı':'Bilinmiyor':'Güncel veri yok'}</strong></div>
  </div>
  <section className="panel detail-meta"><h2>Kaynak bilgileri</h2><dl><div><dt>Gateway</dt><dd>{machine.gateway_id||'—'}</dd></div><div><dt>Kaynak</dt><dd>{machine.source||'—'}</dd></div><div><dt>Kalite</dt><dd>{machine.quality||'—'}</dd></div><div><dt>Son kaynak zamanı</dt><dd>{Number.isFinite(Date.parse(machine.timestamp))?dateLabel(machine.timestamp):'—'}</dd></div></dl></section>
  <section className="panel detail-history">
   <div className="panel-head"><div><h2>Geçmiş sıcaklık ölçümleri</h2><p>{dateLabel(start)} – {dateLabel(window.end)} · TRT · sabit sorgu aralığı</p></div>
   <div className="detail-range"><select aria-label="Geçmiş veri aralığı" className="select-small" value={window.minutes} onChange={e=>refresh(Number(e.target.value))}>{windows.map(w=><option key={w.minutes} value={w.minutes}>{w.label}</option>)}</select><button className="button button-primary" onClick={()=>refresh(window.minutes)}><RotateCw size={14}/> Geçmişi yenile</button></div></div>
   <p className="detail-note">Son 5.000 kayıtla sınırlıdır. İstatistikler yalnızca dönen GOOD kalite ve sayısal sıcaklık ölçümlerini kapsar; tüm aralığın ortalaması olmayabilir.</p>
   {telemetry.status==='loading'?<p role="status">Ölçümler yükleniyor…</p>:telemetry.status==='error'?<p role="alert">Geçmiş veri alınamadı. Yeniden deneyin.</p>:<>
    <div className="detail-kpis detail-statistics" data-testid="history-statistics">
     <div><span>Minimum</span><strong>{fmt(samples.length?Math.min(...samples):null)} °C</strong></div>
     <div><span>Maksimum</span><strong>{fmt(samples.length?Math.max(...samples):null)} °C</strong></div>
     <div><span>Ortalama</span><strong>{fmt(samples.length?samples.reduce((a,b)=>a+b,0)/samples.length:null)} °C</strong></div>
     <div><span>Geçerli / dönen</span><strong>{samples.length} / {telemetry.rows.length}</strong></div>
    </div>
    {telemetry.rows.length>=5000&&<p className="detail-warning">Kayıt sınırına ulaşıldı; aralığın daha eski ölçümleri eksik olabilir.</p>}
    <Period value={period} set={setPeriod}/>
    {!samples.length?<p>Bu aralıkta geçerli sıcaklık ölçümü bulunamadı.</p>:<div className="detail-chart"><ResponsiveContainer width="100%" height="100%"><AreaChart data={chart}><CartesianGrid stroke="#30424e" strokeDasharray="3 5"/><XAxis dataKey="time" type="number" domain={[start,window.end]} tickFormatter={v=>new Date(v).toLocaleTimeString('tr-TR',{timeZone:'Europe/Istanbul',hour:'2-digit',minute:'2-digit'})} tick={{fill:'#9daab4',fontSize:11}}/><YAxis tick={{fill:'#9daab4',fontSize:11}} domain={['dataMin - 20','dataMax + 20']}/><Tooltip labelFormatter={v=>dateLabel(Number(v))} contentStyle={{background:'#17232d',border:'1px solid #30424e'}}/><Area dataKey="actual" name="Ölçülen °C" stroke="var(--accent)" fill="#1579ec22" connectNulls={false} isAnimationActive={false}/><Area dataKey="target" name="Hedef °C" stroke="var(--warm)" fill="none" strokeDasharray="5 5" connectNulls={false} isAnimationActive={false}/></AreaChart></ResponsiveContainer></div>}
   </>}
  </section>
  <section className="panel detail-alarms"><h2>Makine alarm geçmişi</h2><p className="detail-note">Seçili tarih aralığıyla kesişen son 500 alarm kaydı. Durum, sorgu anındaki kayıt durumudur.</p>
   {alarms.status==='loading'?<p role="status">Alarmlar yükleniyor…</p>:alarms.status==='error'?<p role="alert">Alarm geçmişi alınamadı.</p>:!alarms.rows.length?<p>Bu aralıkta alarm kaydı yok.</p>:<div className="detail-alarm-list">{alarms.rows.map(a=><article key={a.id}><div><b>{a.title||a.alarm_code}</b><span>{dateLabel(a.timestamp)} · {a.ended_at?'Bitiş: '+dateLabel(a.ended_at):'Bitiş kaydı yok'}</span></div><span>{a.status==='active'?'Aktif':a.status==='ended'?'Sona erdi':a.status} · {a.severity}</span></article>)}</div>}
   {alarms.rows.length>=500&&<p className="detail-warning">Alarm kayıt sınırına ulaşıldı.</p>}
  </section>
 </div>
}
