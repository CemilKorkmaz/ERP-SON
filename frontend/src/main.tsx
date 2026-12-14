import React,{useEffect,useMemo,useRef,useState} from 'react';
import{createRoot}from'react-dom/client';
import{Activity,AlarmClock,Factory,Flame,LayoutDashboard,Radio,Settings,ShieldCheck,Wifi,WifiOff,Zap,Menu,Search,Bell,ChevronDown,ArrowUpRight,Clock3,MoreHorizontal,RotateCw,LogOut}from'lucide-react';
import{Area,AreaChart,CartesianGrid,ResponsiveContainer,Tooltip,XAxis,YAxis}from'recharts';
import'./style.css';
import { supabase, cloudAuthEnabled, simulationControlsEnabled } from './supabase';
import { LoginScreen } from './LoginScreen';
type Machine={machine_id:string;message_id?:string;factory_id:string;gateway_id?:string;tenant_id?:string;timestamp:string;source:string;quality:string;values:Record<string,unknown>};
const names:Record<string,string>={'furnace-melt-01':'Eritme Fırını 01','furnace-hold-01':'Bekletme Fırını 01','furnace-homo-01':'Homojenizasyon Fırını 01'};
const init:Machine[]=[{machine_id:'furnace-melt-01',factory_id:'demo-factory',timestamp:'',source:'simulation',quality:'UNCERTAIN',values:{}},{machine_id:'furnace-hold-01',factory_id:'demo-factory',timestamp:'',source:'simulation',quality:'UNCERTAIN',values:{}},{machine_id:'furnace-homo-01',factory_id:'demo-factory',timestamp:'',source:'simulation',quality:'UNCERTAIN',values:{}}];
const finiteReading=(value:unknown):value is number=>typeof value==='number'&&Number.isFinite(value);
const sourceTime=(row:Machine)=>Date.parse(row.timestamp);
const mergeHistory=(previous:Machine[],incoming:Machine[],machineId:string)=>{
 const byId=new Map<string,Machine>();
 for(const row of [...previous,...incoming]){
  if(row.machine_id===machineId&&row.message_id&&Number.isFinite(sourceTime(row)))byId.set(row.message_id,row);
 }
 return [...byId.values()].sort((a,b)=>sourceTime(a)-sourceTime(b)).slice(-300);
};
function App({token,onSignOut}:{token:string;onSignOut:()=>void}){const[streamOnline,setStreamOnline]=useState(false);const[alarmsAvailable,setAlarmsAvailable]=useState(false);const machineRequest=useRef(0);const alarmRequest=useRef(0);const healthRequest=useRef(0);const[machines,setMachines]=useState<Machine[]>(cloudAuthEnabled?[]:init);const[alarms,setAlarms]=useState<any[]>([]);const[gatewayHealth,setGatewayHealth]=useState<any[]>([]);const[history,setHistory]=useState<any[]>([]);const[selectedTrendMachine,setSelectedTrendMachine]=useState(cloudAuthEnabled?'':'furnace-melt-01');const[online,setOnline]=useState(false);const[clock,setClock]=useState(new Date());const[menu,setMenu]=useState(false);const[searchText,setSearchText]=useState('');const[simulatorOpen,setSimulatorOpen]=useState(false);const[simulatorMachines,setSimulatorMachines]=useState<any[]>([]);const[simScenarios,setSimScenarios]=useState<Record<string,string>>({});const[simTargets,setSimTargets]=useState<Record<string,string>>({});const[simError,setSimError]=useState('');const trendRequest=useRef(0);const trendMachineRef=useRef(cloudAuthEnabled?'':'furnace-melt-01');const alarmTimer=useRef<ReturnType<typeof setTimeout>|null>(null);const historyTimer=useRef<ReturnType<typeof setTimeout>|null>(null);const pendingHistory=useRef<Map<string,Machine>>(new Map());const alarmSignatures=useRef<Map<string,string>>(new Map());
const load=async()=>{
 const request=++machineRequest.current;
 try{
  const r=await fetch('/api/machines',{headers:{Authorization:`Bearer ${token}`}});
  if(!r.ok)throw Error();
  const received:Machine[]=await r.json();
  if(request!==machineRequest.current)return;
  const rows=received.length?received:(cloudAuthEnabled?[]:init);
  setMachines(prev=>rows.map(row=>{
   const old=prev.find(m=>m.machine_id===row.machine_id&&m.tenant_id===row.tenant_id&&m.factory_id===row.factory_id);
   return old&&Number.isFinite(sourceTime(old))&&sourceTime(old)>=sourceTime(row)?old:row;
  }));
  setOnline(true);
 }catch{if(request===machineRequest.current)setOnline(false)}
};
const loadAlarms=async()=>{
 const request=++alarmRequest.current;
 try{const r=await fetch('/api/alarms',{headers:{Authorization:`Bearer ${token}`}});if(!r.ok)throw Error();
 const rows=await r.json();if(request===alarmRequest.current){setAlarms(rows);setAlarmsAvailable(true)}}
 catch{if(request===alarmRequest.current)setAlarmsAvailable(false)}
};
const loadGatewayHealth=async()=>{
 const request=++healthRequest.current;
 try{const r=await fetch('/api/gateway/health',{headers:{Authorization:`Bearer ${token}`}});if(!r.ok)throw Error();
 const rows=await r.json();if(request===healthRequest.current)setGatewayHealth(rows)}
 catch{if(request===healthRequest.current)setGatewayHealth([])}
};
const loadHistory=async(machineId:string)=>{
 const requestId=++trendRequest.current;
 if(!machineId)return;
 try{const r=await fetch(`/api/telemetry/history?machine_id=${encodeURIComponent(machineId)}&limit=300`,{headers:{Authorization:`Bearer ${token}`}});
 if(!r.ok)throw Error();const rows:Machine[]=await r.json();
 if(requestId===trendRequest.current&&machineId===trendMachineRef.current)setHistory(prev=>mergeHistory(prev,rows,machineId))}
 catch{/* Keep same-machine live samples; a failed history refresh is not an empty history. */}
};
const scheduleAlarmRefresh=()=>{if(alarmTimer.current)clearTimeout(alarmTimer.current);alarmTimer.current=setTimeout(()=>{alarmTimer.current=null;void loadAlarms()},500)};
const handleTelemetryBatch=(rows:Machine[])=>{
 const valid=rows.filter(row=>row?.machine_id&&row.tenant_id&&row.factory_id&&Number.isFinite(sourceTime(row))&&row.values&&typeof row.values==='object');
 if(!valid.length)return;
 setMachines(prev=>{
  const next=new Map(prev.map(m=>[m.machine_id,m]));
  for(const row of valid){const old=next.get(row.machine_id);
   if(!old||!Number.isFinite(sourceTime(old))||sourceTime(row)>=sourceTime(old))next.set(row.machine_id,row)}
  return [...next.values()]
 });
 const selectedRows=valid.filter(row=>row.machine_id===trendMachineRef.current&&row.message_id);
 if(selectedRows.length){
  const selected=trendMachineRef.current;
  for(const row of selectedRows)pendingHistory.current.set(row.message_id!,row);
  if(!historyTimer.current)historyTimer.current=setTimeout(()=>{
   historyTimer.current=null;const updates=[...pendingHistory.current.values()];pendingHistory.current.clear();
   if(selected===trendMachineRef.current)setHistory(prev=>mergeHistory(prev,updates,selected))
  },750)
 }
 const alarmChanged=valid.some(row=>{
  const flags=Object.fromEntries(Object.entries(row.values).filter(([key])=>key==='alarm_active'||key==='fault'||key.endsWith('_alarm')).sort(([a],[b])=>a.localeCompare(b)));
  if(!Object.keys(flags).length)return false;
  const signature=JSON.stringify(flags);const key=`${row.tenant_id}/${row.factory_id}/${row.machine_id}`;
  const previous=alarmSignatures.current.get(key);alarmSignatures.current.set(key,signature);
  return previous!==signature&&(previous!==undefined||Object.values(flags).some(Boolean))
 });
 if(alarmChanged)scheduleAlarmRefresh();
};
const selectTrendMachine=(machineId:string)=>{
 if(historyTimer.current)clearTimeout(historyTimer.current);
 historyTimer.current=null;pendingHistory.current.clear();
 trendMachineRef.current=machineId;setSelectedTrendMachine(machineId);setHistory([]);
 void loadHistory(machineId);
};
useEffect(()=>{
 if(!machines.some(m=>m.machine_id===trendMachineRef.current)){
  const first=machines[0]?.machine_id||'';
  if(first!==trendMachineRef.current)selectTrendMachine(first);
 }
},[machines]);
const refreshSimulator=async()=>{try{const r=await fetch('/simulator/api/simulator/machines');if(!r.ok)throw Error('Simulator API yanıt vermedi');setSimulatorMachines(await r.json());setSimError('')}catch(e){setSimError(String(e))}};
const applyScenario=async(machineId:string)=>{try{const r=await fetch(`/simulator/api/simulator/machines/${machineId}/scenario`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({scenario:simScenarios[machineId]||'HEATING',target_temperature:simTargets[machineId]?Number(simTargets[machineId]):null})});if(!r.ok)throw Error((await r.text())||'Komut reddedildi');await refreshSimulator();await load()}catch(e){setSimError(String(e))}};
const triggerSimulationEvent=async(machineId:string,event:string)=>{try{const r=await fetch(`/simulator/api/simulator/machines/${machineId}/events`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({event,enabled:true})});if(!r.ok)throw Error((await r.text())||'Olay reddedildi');await refreshSimulator();await load()}catch(e){setSimError(String(e))}};
useEffect(()=>{
 let disposed=false;let ws:WebSocket|undefined;let reconnectTimer:ReturnType<typeof setTimeout>|undefined;let retry=1000;
 const refresh=()=>{void load();void loadAlarms();void loadGatewayHealth();void loadHistory(trendMachineRef.current)};
 const reconnect=()=>{
  if(disposed||reconnectTimer!==undefined)return;
  reconnectTimer=setTimeout(()=>{reconnectTimer=undefined;connect()},retry);
  retry=Math.min(15000,retry*2);
 };
 const connect=()=>{
  if(disposed)return;
  try{
   const p=location.protocol==='https:'?'wss':'ws';
   const socket=new WebSocket(`${p}://${location.host}/api/ws/telemetry?token=${encodeURIComponent(token)}`);ws=socket;
   socket.onmessage=e=>{if(disposed||ws!==socket)return;try{const event=JSON.parse(e.data);
    if(event.type==='telemetry')handleTelemetryBatch([event.data]);
    else if(event.type==='telemetry_batch'&&Array.isArray(event.data))handleTelemetryBatch(event.data)
   }catch{}};
   socket.onopen=()=>{if(disposed||ws!==socket)return;retry=1000;setStreamOnline(true);refresh()};
   socket.onclose=()=>{if(disposed||ws!==socket)return;setStreamOnline(false);reconnect()};
   socket.onerror=()=>{if(!disposed&&ws===socket)socket.close()};
  }catch{setStreamOnline(false);reconnect()}
 };
 refresh();connect();
 const poll=setInterval(()=>{void load();if(!ws||ws.readyState!==WebSocket.OPEN)void loadHistory(trendMachineRef.current)},15000);
 const alarmPoll=setInterval(loadAlarms,60000);const healthPoll=setInterval(loadGatewayHealth,30000);
 const tick=setInterval(()=>setClock(new Date()),1000);
 return()=>{
  disposed=true;machineRequest.current++;alarmRequest.current++;healthRequest.current++;trendRequest.current++;
  clearInterval(poll);clearInterval(alarmPoll);clearInterval(healthPoll);clearInterval(tick);
  if(reconnectTimer!==undefined)clearTimeout(reconnectTimer);
  if(alarmTimer.current)clearTimeout(alarmTimer.current);alarmTimer.current=null;
  if(historyTimer.current)clearTimeout(historyTimer.current);historyTimer.current=null;
  pendingHistory.current.clear();ws?.close();
 };
},[]);
const usable=(m:Machine)=>finiteReading(m.values?.temperature_actual)&&Number.isFinite(sourceTime(m));
const fresh=(m:Machine)=>usable(m)&&m.quality==='GOOD'&&clock.getTime()-sourceTime(m)>=-5000&&clock.getTime()-sourceTime(m)<15000;
const active=machines.filter(m=>fresh(m)&&m.values.burner_active===true).length;
const freshCount=machines.filter(fresh).length;
const activeAlarms=alarms.filter(a=>a.status==='active');
const latest=machines.filter(usable).sort((a,b)=>sourceTime(b)-sourceTime(a))[0];
const latestAgeSeconds=latest?Math.floor((clock.getTime()-sourceTime(latest))/1000):undefined;
const gatewayStatus=gatewayHealth.find(g=>g.gateway_id===latest?.gateway_id);
const gatewayFresh=Boolean(latest&&fresh(latest));
const selectedMachine=machines.find(m=>m.machine_id===selectedTrendMachine);
const selectedReading=selectedMachine&&usable(selectedMachine)&&selectedMachine.quality==='GOOD'?{temp:selectedMachine.values.temperature_actual as number,target:finiteReading(selectedMachine.values.temperature_target)?selectedMachine.values.temperature_target:undefined}:undefined;
const chart=useMemo(()=>history.filter(row=>row.machine_id===selectedTrendMachine&&Number.isFinite(Date.parse(row.timestamp))).map(row=>({time:new Date(row.timestamp).toLocaleTimeString('tr-TR',{hour:'2-digit',minute:'2-digit',second:'2-digit',timeZone:'Europe/Istanbul'}),actual:row.quality==='GOOD'&&finiteReading(row.values?.temperature_actual)?row.values.temperature_actual:undefined,target:row.quality==='GOOD'&&finiteReading(row.values?.temperature_target)?row.values.temperature_target:undefined})),[history,selectedTrendMachine]);
const visibleMachines=machines.filter(m=>(names[m.machine_id]||m.machine_id).toLocaleLowerCase('tr').includes(searchText.toLocaleLowerCase('tr')));
return <div className="shell"><aside className={`sidebar ${menu?'show':''}`}><div className="brand"><div className="brand-mark"><Factory size={21}/></div><div><b>FORGE<span>OS</span></b><small>INDUSTRIAL CLOUD</small></div><button className="side-close" onClick={()=>setMenu(false)}>×</button></div><div className="tenant"><div className="tenant-icon">A</div><div><b>{cloudAuthEnabled?'Bulut tenant kapsamı':'Alüminyum Demo A.Ş.'}</b><small>{cloudAuthEnabled?'Yetki kapsamı API oturumundan':'İstanbul · TR'}</small></div><ChevronDown size={15}/></div><nav><div className="nav-label">OPERASYON</div><div className="nav-item selected"><LayoutDashboard size={17}/><span>Genel Bakış</span></div><div className="nav-label">BU SÜRÜM</div><div className="nav-note">Canlı izleme · makine özeti · simülatör kontrolleri</div><div className="nav-label">YOL HARİTASI</div><div className="nav-note">MES, bakım, stok ve raporlama modülleri henüz geliştirilmedi.</div></nav><div className="sidebar-bottom"><div className="security"><ShieldCheck size={16}/><div><b>Güvenli izleme</b><small>Salt okunur bağlantı</small></div></div><div className="profile"><div className="avatar">YK</div><div><b>Yönetici Kullanıcı</b><small>Demo · İzleyici</small></div>{cloudAuthEnabled&&<button className="profile-logout" onClick={onSignOut} title="Çıkış"><LogOut size={15}/></button>}</div><div className="version">ForgeOS v0.1.0 <span>DEMO</span></div></div></aside>
<main className="main"><header className="topbar"><div className="top-left"><button className="mobile-menu" onClick={()=>setMenu(!menu)}><Menu/></button><div className="crumb">Operasyon <span>/</span> <b>Genel Bakış</b></div></div><div className="top-right"><div className="search"><Search size={15}/><input aria-label="Makine ara" value={searchText} onChange={e=>setSearchText(e.target.value)} placeholder="Makine ara..."/></div><div className="connection"><i className={online?'dot green':'dot red'}/>{online?'API erişilebilir':'API bağlantısı yok'}</div><div className="connection" data-testid="stream-status"><i className={streamOnline?'dot green':'dot amber'}/>{streamOnline?'Canlı bağlantı açık':'Canlı bağlantı yok · API yedeği'}</div><button className="icon-button" title="Yenile" onClick={load}><RotateCw size={17}/></button><button className="icon-button notification" title="Bildirimler" onClick={()=>document.getElementById('events')?.scrollIntoView({behavior:'smooth'})}><Bell size={17}/>{alarmsAvailable&&activeAlarms.length>0&&<i/>}</button><div className="user-mini">YK</div></div></header>
<div className="content"><div className="page-head"><div><div className="eyebrow">{clock.toLocaleDateString('tr-TR',{weekday:'long',day:'2-digit',month:'long',year:'numeric',timeZone:'Europe/Istanbul'}).toLocaleUpperCase('tr-TR')} <span>•</span> {clock.toLocaleTimeString('tr-TR',{hour:'2-digit',minute:'2-digit',second:'2-digit',timeZone:'Europe/Istanbul'})} TRT</div><h1>Operasyon Merkezi</h1><p>{cloudAuthEnabled?'Yetkili tenant API kapsamındaki makine durumları ve veri akışı.':'Sanal tesis telemetrisi, makine durumları ve veri akışı izleme.'}</p></div><div className="head-actions"><span className="date-range">Canlı operasyon görünümü</span><button className="button button-primary" onClick={load}><RotateCw size={15}/> Verileri yenile</button></div></div>
<div className="notice"><span className="sim-icon"><Activity size={14}/></span><span><b>{cloudAuthEnabled?'Bulut entegrasyon modu':'Simülasyon ortamı'}</b> {cloudAuthEnabled?'Veriler yetkili API oturumundan yüklenir; simulation kaynaklı test ölçümleri gerçek üretim verisi değildir.':'Bu panelde gösterilen ölçümler sanal OPC UA simülatöründen gelir, gerçek üretim verisi değildir.'}</span>{simulationControlsEnabled&&<button className="sim-control-button" onClick={()=>{const open=!simulatorOpen;setSimulatorOpen(open);if(open)refreshSimulator()}}>Simülatörü yönet</button>}<span className="notice-live"><i className="dot amber"/> {freshCount>0?'GÜNCEL VERİ VAR':'GÜNCEL VERİ YOK'}</span></div>
{simulationControlsEnabled&&simulatorOpen&&<section className="panel simulator-panel"><div className="panel-head"><div><h2>İzole simülatör kontrolleri</h2><p>Yalnızca sanal makine durumunu değiştirir; PLC'ye komut göndermez.</p></div><button className="text-link" onClick={refreshSimulator}>Durumu yenile</button></div>{simError&&<div className="sim-error">Simülatör bağlantı hatası: {simError}</div>}<div className="sim-controls">{simulatorMachines.map((m:any)=><div className="sim-control-row" key={m.machine_id}><div><b>{names[m.machine_id]||m.machine_id}</b><small>{m.values?.temperature_actual??'—'} °C · {m.state} · {m.source}</small></div><select value={simScenarios[m.machine_id]||m.state} onChange={e=>setSimScenarios({...simScenarios,[m.machine_id]:e.target.value})}><option>OFF</option><option>HEATING</option><option>HOLDING</option><option>PRODUCTION</option><option>COOLING</option><option>FAULT</option><option>MAINTENANCE</option></select><input aria-label="Simüle hedef sıcaklık" type="number" placeholder="Hedef °C" value={simTargets[m.machine_id]||''} onChange={e=>setSimTargets({...simTargets,[m.machine_id]:e.target.value})}/><button className="button button-primary" onClick={()=>applyScenario(m.machine_id)}>Uygula</button><button className="button button-quiet" onClick={()=>triggerSimulationEvent(m.machine_id,'high_temperature')}>Test alarmı</button></div>)}</div></section>}
<div className="stat-grid"><Stat icon={<Factory/>} label="TESİS" value={String(new Set(machines.map(m=>m.factory_id)).size).padStart(2,'0')} sub={cloudAuthEnabled?'API kapsamındaki fabrikalar':'Demo fabrika'} color="blue"/><Stat icon={<Activity/>} label="MAKİNE" value={String(machines.length).padStart(2,'0')} sub={`${active} brülör aktif · ${machines.length-freshCount} güncel/geçerli veri yok`} color="mint"/><Stat icon={<AlarmClock/>} label="AKTİF ALARM" value={alarmsAvailable?String(activeAlarms.length).padStart(2,'0'):'—'} sub={!alarmsAvailable?'Alarm verisi doğrulanamadı':activeAlarms.length?'İnceleme gerekiyor':'Aktif alarm yok'} color={activeAlarms.length||!alarmsAvailable?'orange':'mint'}/><Stat icon={<Zap/>} label="ANLIK GÜÇ" value="—" sub="Güç tag'i eşleştirilmemiş" color="violet"/></div>
<div className="main-grid"><section className="panel chart-panel"><div className="panel-head"><div><h2>Sıcaklık trendi</h2><p>{names[selectedTrendMachine]||selectedTrendMachine} · Ölçülen ve hedef sıcaklık · {selectedMachine?(fresh(selectedMachine)?'Güncel': 'Güncel/geçerli veri yok'):'Makine bekleniyor'}</p></div><select aria-label="Trend makinesi" className="select-small" value={selectedTrendMachine} onChange={e=>selectTrendMachine(e.target.value)}>{machines.map(m=><option key={m.machine_id} value={m.machine_id}>{names[m.machine_id]||m.machine_id}</option>)}</select></div><div className="chart-legend"><span><i className="legend-dot actual"/>Ölçülen sıcaklık <b>{selectedReading?.temp??'—'}°C</b></span><span><i className="legend-dot target"/>Hedef sıcaklık <b>{selectedReading?.target??'—'}°C</b></span></div><div className="chart-area">{!chart.length&&<div className="chart-empty">Henüz telemetri yok. Gerçek OPC UA gateway verisi beklenecek.</div>}<ResponsiveContainer width="100%" height="100%"><AreaChart data={chart} margin={{top:8,right:8,left:-20,bottom:0}}><defs><linearGradient id="tempFill" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stopColor="#1dc6a3" stopOpacity={0.2}/><stop offset="95%" stopColor="#1dc6a3" stopOpacity={0}/></linearGradient></defs><CartesianGrid stroke="#263541" strokeDasharray="3 5" vertical={false}/><XAxis dataKey="time" tick={{fill:'#71808c',fontSize:11}} tickLine={false} axisLine={false}/><YAxis domain={['dataMin - 60','dataMax + 60']} tick={{fill:'#71808c',fontSize:11}} tickLine={false} axisLine={false}/><Tooltip contentStyle={{background:'#17232d',border:'1px solid #2a3b48',borderRadius:8,color:'#e5edf2'}}/><Area type="monotone" dataKey="actual" stroke="#22c7a5" strokeWidth={2.5} fill="url(#tempFill)" connectNulls={false} name="Ölçülen"/><Area type="monotone" dataKey="target" stroke="#edaa55" strokeWidth={1.8} strokeDasharray="5 5" fill="none" connectNulls={false} name="Hedef"/></AreaChart></ResponsiveContainer></div><div className="chart-foot"><span><i className={`dot ${chart.length?'green':'gray'}`}/> {chart.length?`${chart.length} saklanmış ölçüm`:'Geçmiş ölçüm yok'}</span><span className="chart-source">Kaynak timestamp · {selectedMachine?.source||'kaynak bekleniyor'}</span></div></section>
<section className="panel status-panel"><div className="panel-head"><div><h2>Üretim durumu</h2><p>Tesis genelindeki makineler</p></div><span className="event-count">{machines.length} {cloudAuthEnabled?'API makine kaydı':'tanımlı demo makine'}</span></div><div className="machine-list">{visibleMachines.map((m,i)=>{const temp=Number(m.values.temperature_actual);const val=usable(m);const isFresh=fresh(m);const bad=m.quality!=='GOOD';const state=!val?'VERİ BEKLENİYOR':bad?'VERİ KALİTESİ · '+m.quality:!isFresh?'ESKİ / GEÇERSİZ ZAMAN · '+String(m.values.machine_state||'SON DURUM'):String(m.values.machine_state||'DURUM BİLİNMİYOR');return <div className="machine-row" key={m.machine_id}><div className={`machine-icon mi-${i}`}><Flame size={18}/></div><div className="machine-info"><b>{names[m.machine_id]||m.machine_id}</b><small><i className={`dot ${isFresh?'green':val?'amber':'gray'}`}/>{state}</small></div><div className="machine-reading"><b>{val&&!bad?temp.toFixed(1):'—'}<small>°C</small></b><span>{val?(isFresh?`Hedef ${m.values.temperature_target??'—'}°`:`Son veri ${new Date(m.timestamp).toLocaleTimeString('tr-TR',{timeZone:'Europe/Istanbul'})} · eski`):'Son veri yok'}</span></div></div>})}{visibleMachines.length===0&&<div className="empty-events">Eşleşen makine bulunamadı.</div>}</div></section></div>
<div className="bottom-grid"><section className="panel gateway-panel"><div className="panel-head"><div><h2>Son gateway telemetrisi</h2><p>Veri tazeliği · makine kaynak zamanına göre</p></div><span className={`status-pill ${gatewayFresh?'pill-green':'pill-red'}`}><i className="dot"/>{gatewayFresh?'GÜNCEL':'VERİ ESKİ / YOK'}</span></div><div className="gateway-details"><div className="gateway-visual"><div className="gw-ring"><Radio size={24}/><i/></div></div><div className="gateway-meta"><b>{latest?.gateway_id|| (cloudAuthEnabled?'Gateway verisi bekleniyor':'GW-IST-DEMO-01')}</b><span>Son veri: {latest?.timestamp?new Date(latest.timestamp).toLocaleTimeString('tr-TR',{timeZone:'Europe/Istanbul'}):'henüz alınmadı'} · Veri yaşı: {latestAgeSeconds===undefined?'—':`${latestAgeSeconds} sn`} · Kuyruk: {gatewayStatus?.pending_count??'heartbeat bekleniyor'}{gatewayStatus?` (canlı ${gatewayStatus.details?.live_pending??0}, geçmiş ${gatewayStatus.details?.history_pending??0}, hata ${gatewayStatus.details?.error_queue??0}, engelli ${gatewayStatus.details?.blocked_pending??0}, en eski ${gatewayStatus.details?.oldest_pending_age_seconds??0} sn)`:''}</span><div className="gw-tags"><span><Wifi size={13}/> Kaynak: {latest?.source||'—'}</span><span><Wifi size={13}/> OPC UA read</span><span><ShieldCheck size={13}/> Salt okunur</span></div></div></div><div className="gateway-foot"><span><i className={`dot ${gatewayFresh?'green':'gray'}`}/> Son telemetri {gatewayFresh?'15 sn içinde':'15 sn’den eski veya yok'}</span><span><i className={`dot ${online?'green':'red'}`}/> API {online?'erişilebilir':'erişilemiyor'}</span></div></section>
<section id="events" className="panel activity-panel"><div className="panel-head"><div><h2>Son olaylar</h2><p>Makine ve alarm hareketleri</p></div><span className="event-count">{alarms.length} alarm kaydı</span></div><div className="event-list">{alarms.length?alarms.slice(0,3).map((a,i)=><div className="event-row" key={i}><div className="event-icon warn"><AlarmClock size={15}/></div><div><b>{names[a.machine_id]||a.machine_id} · {a.title||a.alarm_code||'Alarm'} · {a.status==='active'?'Aktif':a.status==='ended'?'Sona erdi':a.status||'Bilinmiyor'}</b><small>{new Date(a.timestamp).toLocaleString('tr-TR',{timeZone:'Europe/Istanbul'})} · {a.source==='simulation'?'Simülasyon':'PLC'}</small></div><span className="event-level">{a.severity||'—'}</span></div>):<div className="empty-events"><div className="empty-check"><ShieldCheck size={20}/></div><div><b>Yeni olay bulunmuyor</b><small>Aktif alarm veya sistem olayı oluştuğunda burada gösterilir.</small></div></div>}</div></section></div>
<footer><span>© 2026 ForgeOS Industrial Cloud</span><span><i className={online?'dot green':'dot red'}/> API {online?'sağlıklı':'erişilemiyor'} <span className="foot-sep">·</span> Tüm saatler Europe/Istanbul</span></footer></div></main></div>}
function Stat({icon,label,value,unit,sub,color}:{icon:React.ReactNode;label:string;value:string;unit?:string;sub:string;color:string}){return <div className="stat-card"><div className="stat-top"><span>{label}</span><div className={`stat-icon ${color}`}>{icon}</div></div><div className="stat-value">{value}<small>{unit}</small></div><div className="stat-sub">{sub}</div></div>}
function Root(){
 const [token,setToken]=useState<string|null>(cloudAuthEnabled?null:(localStorage.getItem('erp-token')||'demo-viewer-token'));
 const [checking,setChecking]=useState(cloudAuthEnabled);
 useEffect(()=>{
  if(!cloudAuthEnabled||!supabase){setChecking(false);return}
  let alive=true;
  const applySession=async(session:any)=>{
   if(!alive)return;
   if(!session){setToken(null);return}
   const assurance=await supabase!.auth.mfa.getAuthenticatorAssuranceLevel();
   if(!alive)return;
   if(assurance.data?.nextLevel==='aal2'&&assurance.data.currentLevel!=='aal2'){setToken(null);return}
   setToken(session.access_token);
  };
  supabase.auth.getSession().then(({data})=>applySession(data.session)).finally(()=>{if(alive)setChecking(false)});
  const {data:{subscription}}=supabase.auth.onAuthStateChange((_event,session)=>{void applySession(session)});
  return()=>{alive=false;subscription.unsubscribe()};
 },[]);
 const signOut=async()=>{if(supabase)await supabase.auth.signOut();setToken(null)};
 if(checking)return <div className="auth-loading">Güvenli oturum doğrulanıyor…</div>;
 if(!token)return <LoginScreen/>;
 return <App key={token} token={token} onSignOut={signOut}/>;
}
createRoot(document.getElementById('root')!).render(<React.StrictMode><Root/></React.StrictMode>);
