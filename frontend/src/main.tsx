import {Monitor} from './Monitor';
import {Management,OperationNav} from './Management';
import React,{useEffect,useMemo,useRef,useState} from 'react';
import{createRoot}from'react-dom/client';
import{Activity,AlarmClock,Factory,Flame,LayoutDashboard,Radio,Settings,ShieldCheck,Wifi,WifiOff,Zap,Menu,Search,Bell,ChevronDown,ArrowUpRight,Clock3,MoreHorizontal,RotateCw,LogOut}from'lucide-react';
import{Area,AreaChart,CartesianGrid,ResponsiveContainer,Tooltip,XAxis,YAxis}from'recharts';
import'./style.css';
import { supabase, cloudAuthEnabled, simulationControlsEnabled } from './supabase';
import { LoginScreen } from './LoginScreen';
import { MachineDetail } from './MachineDetail';
import './appearance.css';
import './workforce.css';
type Machine={machine_name?:string;machine_id:string;message_id?:string;factory_id:string;gateway_id?:string;tenant_id?:string;timestamp:string;source:string;quality:string;values:Record<string,unknown>};
const names:Record<string,string>={'furnace-melt-01':'Eritme Fırını 01','furnace-hold-01':'Bekletme Fırını 01','furnace-homo-01':'Homojenizasyon Fırını 01'};
const init:Machine[]=[{machine_id:'furnace-melt-01',factory_id:'demo-factory',timestamp:'',source:'simulation',quality:'UNCERTAIN',values:{}},{machine_id:'furnace-hold-01',factory_id:'demo-factory',timestamp:'',source:'simulation',quality:'UNCERTAIN',values:{}},{machine_id:'furnace-homo-01',factory_id:'demo-factory',timestamp:'',source:'simulation',quality:'UNCERTAIN',values:{}}];
const finiteReading=(value:unknown):value is number=>typeof value==='number'&&Number.isFinite(value);
const sourceTime=(row:Machine)=>Date.parse(row.timestamp);
const factoryKey=(row:{tenant_id?:string;factory_id:string})=>JSON.stringify([row.tenant_id||'',row.factory_id]);
const machineLabel=(m:Machine)=>m.machine_name||names[m.machine_id]||m.machine_id;
const stateLabel=(value:unknown)=>({OFF:'Kapalı',HEATING:'Isınıyor',HOLDING:'Bekletme',PRODUCTION:'Üretimde',COOLING:'Soğutma',FAULT:'Arıza',MAINTENANCE:'Bakım'} as Record<string,string>)[String(value)]||'Durum bilinmiyor';
const mergeHistory=(previous:Machine[],incoming:Machine[],machineId:string)=>{
 const byId=new Map<string,Machine>();
 for(const row of [...previous,...incoming]){
  if(row.machine_id===machineId&&row.message_id&&Number.isFinite(sourceTime(row)))byId.set(row.message_id,row);
 }
 return [...byId.values()].sort((a,b)=>sourceTime(a)-sourceTime(b)).slice(-300);
};
function App({token,onSignOut}:{token:string;onSignOut:()=>void}){const[detailId,setDetailId]=useState('');const[factoryScope,setFactoryScope]=useState('');const[factoryNames,setFactoryNames]=useState<Record<string,string>>({});const factoryRequest=useRef(0);const[statusFilter,setStatusFilter]=useState('all');const[streamOnline,setStreamOnline]=useState(false);const[alarmsAvailable,setAlarmsAvailable]=useState(false);const machineRequest=useRef(0);const alarmRequest=useRef(0);const healthRequest=useRef(0);const[machines,setMachines]=useState<Machine[]>(cloudAuthEnabled?[]:init);const[alarms,setAlarms]=useState<any[]>([]);const[gatewayHealth,setGatewayHealth]=useState<any[]>([]);const[history,setHistory]=useState<any[]>([]);const[selectedTrendMachine,setSelectedTrendMachine]=useState(cloudAuthEnabled?'':'furnace-melt-01');const[online,setOnline]=useState(false);const[clock,setClock]=useState(new Date());const[menu,setMenu]=useState(false);const[searchText,setSearchText]=useState('');const[simulatorOpen,setSimulatorOpen]=useState(false);const[simulatorMachines,setSimulatorMachines]=useState<any[]>([]);const[simScenarios,setSimScenarios]=useState<Record<string,string>>({});const[simTargets,setSimTargets]=useState<Record<string,string>>({});const[simError,setSimError]=useState('');const trendRequest=useRef(0);const trendMachineRef=useRef(cloudAuthEnabled?'':'furnace-melt-01');const alarmTimer=useRef<ReturnType<typeof setTimeout>|null>(null);const historyTimer=useRef<ReturnType<typeof setTimeout>|null>(null);const pendingHistory=useRef<Map<string,Machine>>(new Map());const alarmSignatures=useRef<Map<string,string>>(new Map());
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
   return old&&Number.isFinite(sourceTime(old))&&sourceTime(old)>sourceTime(row)?{...old,machine_name:row.machine_name}:row;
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
   if(!old||!Number.isFinite(sourceTime(old))||sourceTime(row)>=sourceTime(old))next.set(row.machine_id,{...row,machine_name:old?.machine_name})}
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
const loadFactories=async()=>{
 const request=++factoryRequest.current;
 try{
  const r=await fetch('/api/factories',{headers:{Authorization:`Bearer ${token}`}});
  if(!r.ok)throw Error();
  const rows:{id:string;tenant_id:string;name:string}[]=await r.json();
  if(request===factoryRequest.current)setFactoryNames(Object.fromEntries(rows.filter(r=>r.id&&r.tenant_id&&r.name).map(r=>[factoryKey({tenant_id:r.tenant_id,factory_id:r.id}),r.name])));
 }catch{if(request===factoryRequest.current)setFactoryNames({})}
};
const scopedMachines=useMemo(()=>machines.filter(m=>!factoryScope||factoryKey(m)===factoryScope),[machines,factoryScope]);
const selectTrendMachine=(machineId:string)=>{
 if(historyTimer.current)clearTimeout(historyTimer.current);
 historyTimer.current=null;pendingHistory.current.clear();
 trendMachineRef.current=machineId;setSelectedTrendMachine(machineId);setHistory([]);
 void loadHistory(machineId);
};
useEffect(()=>{
 if(!scopedMachines.some(m=>m.machine_id===trendMachineRef.current)){
  const first=scopedMachines[0]?.machine_id||'';
  if(first!==trendMachineRef.current)selectTrendMachine(first);
 }
},[scopedMachines]);
const refreshSimulator=async()=>{try{const r=await fetch('/simulator/api/simulator/machines');if(!r.ok)throw Error('Simulator API yanıt vermedi');setSimulatorMachines(await r.json());setSimError('')}catch(e){setSimError(String(e))}};
const applyScenario=async(machineId:string)=>{try{const r=await fetch(`/simulator/api/simulator/machines/${machineId}/scenario`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({scenario:simScenarios[machineId]||simulatorMachines.find(m=>m.machine_id===machineId)?.state,target_temperature:simTargets[machineId]?Number(simTargets[machineId]):null})});if(!r.ok)throw Error((await r.text())||'Komut reddedildi');await refreshSimulator();await load()}catch(e){setSimError(String(e))}};
const triggerSimulationEvent=async(machineId:string,event:string,enabled:boolean)=>{try{const r=await fetch(`/simulator/api/simulator/machines/${machineId}/events`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({event,enabled})});if(!r.ok)throw Error((await r.text())||'Olay reddedildi');await refreshSimulator();await load()}catch(e){setSimError(String(e))}};
useEffect(()=>{
 let disposed=false;let ws:WebSocket|undefined;let reconnectTimer:ReturnType<typeof setTimeout>|undefined;let retry=1000;
 const refresh=()=>{void load();void loadAlarms();void loadGatewayHealth();void loadFactories();void loadHistory(trendMachineRef.current)};
 const reconnect=()=>{
  if(disposed||reconnectTimer!==undefined)return;
  reconnectTimer=setTimeout(()=>{reconnectTimer=undefined;connect()},retry);
  retry=Math.min(15000,retry*2);
 };
 const connect=()=>{
  if(disposed)return;
  try{
   const p=location.protocol==='https:'?'wss':'ws';
   if(cloudAuthEnabled && p!=='wss'){setStreamOnline(false);return}
   const socket=new WebSocket(`${p}://${location.host}/api/ws/telemetry`);ws=socket;
   socket.onmessage=e=>{if(disposed||ws!==socket)return;try{const event=JSON.parse(e.data);
    if(event.type==='authenticated'){retry=1000;setStreamOnline(true);refresh();return}
    if(event.type==='telemetry')handleTelemetryBatch([event.data]);
    else if(event.type==='telemetry_batch'&&Array.isArray(event.data))handleTelemetryBatch(event.data)
   }catch{}};
   socket.onopen=()=>{if(disposed||ws!==socket){socket.close();return}socket.send(token)};
   socket.onclose=()=>{if(disposed||ws!==socket)return;setStreamOnline(false);reconnect()};
   socket.onerror=()=>{if(!disposed&&ws===socket)socket.close()};
  }catch{setStreamOnline(false);reconnect()}
 };
 refresh();connect();
 const poll=setInterval(()=>{void load();if(!ws||ws.readyState!==WebSocket.OPEN)void loadHistory(trendMachineRef.current)},15000);
 const alarmPoll=setInterval(()=>{void loadAlarms();void loadFactories()},60000);const healthPoll=setInterval(loadGatewayHealth,30000);
 const tick=setInterval(()=>setClock(new Date()),1000);
 return()=>{
  disposed=true;factoryRequest.current++;machineRequest.current++;alarmRequest.current++;healthRequest.current++;trendRequest.current++;
  clearInterval(poll);clearInterval(alarmPoll);clearInterval(healthPoll);clearInterval(tick);
  if(reconnectTimer!==undefined)clearTimeout(reconnectTimer);
  if(alarmTimer.current)clearTimeout(alarmTimer.current);alarmTimer.current=null;
  if(historyTimer.current)clearTimeout(historyTimer.current);historyTimer.current=null;
  pendingHistory.current.clear();ws?.close();
 };
},[]);
const usable=(m:Machine)=>finiteReading(m.values?.temperature_actual)&&Number.isFinite(sourceTime(m));
const fresh=(m:Machine)=>usable(m)&&m.quality==='GOOD'&&clock.getTime()-sourceTime(m)>=-5000&&clock.getTime()-sourceTime(m)<15000;
const active=scopedMachines.filter(m=>fresh(m)&&m.values.burner_active===true).length;
const freshCount=scopedMachines.filter(fresh).length;
const scopedAlarms=alarms.filter(a=>!factoryScope||factoryKey(a)===factoryScope);
const activeAlarms=scopedAlarms.filter(a=>a.status==='active');
const latest=scopedMachines.filter(usable).sort((a,b)=>sourceTime(b)-sourceTime(a))[0];
const latestAgeSeconds=latest?Math.floor((clock.getTime()-sourceTime(latest))/1000):undefined;
const gatewayStatus=gatewayHealth.find(g=>g.gateway_id===latest?.gateway_id);
const gatewayFresh=Boolean(latest&&fresh(latest));
const selectedMachine=scopedMachines.find(m=>m.machine_id===selectedTrendMachine);
const detailMachine=scopedMachines.find(m=>m.machine_id===detailId);
const selectedReading=selectedMachine&&usable(selectedMachine)&&selectedMachine.quality==='GOOD'?{temp:selectedMachine.values.temperature_actual as number,target:finiteReading(selectedMachine.values.temperature_target)?selectedMachine.values.temperature_target:undefined}:undefined;
const chart=useMemo(()=>history.filter(row=>row.machine_id===selectedTrendMachine&&(!factoryScope||factoryKey(row)===factoryScope)&&Number.isFinite(Date.parse(row.timestamp))).map(row=>({time:new Date(row.timestamp).toLocaleTimeString('tr-TR',{hour:'2-digit',minute:'2-digit',second:'2-digit',timeZone:'Europe/Istanbul'}),actual:row.quality==='GOOD'&&finiteReading(row.values?.temperature_actual)?row.values.temperature_actual:undefined,target:row.quality==='GOOD'&&finiteReading(row.values?.temperature_target)?row.values.temperature_target:undefined})),[history,selectedTrendMachine,factoryScope]);
const factoryOptions=[...new Map(machines.map(m=>[factoryKey(m),factoryNames[factoryKey(m)]||m.factory_id])).entries()].sort((a,b)=>a[1].localeCompare(b[1],'tr'));
const qualityState=(m:Machine)=>!usable(m)?'missing':m.quality!=='GOOD'?'quality':!fresh(m)?'stale':'fresh';
const visibleMachines=scopedMachines.filter(m=>{
 const query=searchText.trim().toLocaleLowerCase('tr');
 return (!query||[machineLabel(m),m.machine_id,m.factory_id,factoryNames[factoryKey(m)]||''].some(v=>v.toLocaleLowerCase('tr').includes(query)))
  &&(statusFilter==='all'||(statusFilter==='active'?fresh(m)&&m.values.burner_active===true:statusFilter==='fault'?fresh(m)&&m.values.machine_state==='FAULT':qualityState(m)===statusFilter));
}).sort((a,b)=>Number(fresh(b))-Number(fresh(a))||machineLabel(a).localeCompare(machineLabel(b),'tr',{numeric:true}));
const changeFactory=(scope:string)=>{
 setFactoryScope(scope);
 const candidates=machines.filter(m=>!scope||factoryKey(m)===scope);
 if(!candidates.some(m=>m.machine_id===trendMachineRef.current))selectTrendMachine(candidates[0]?.machine_id||'');
};
const managementEnabled=cloudAuthEnabled&&import.meta.env.VITE_ERP_MANAGEMENT==='true';
const route=()=>location.hash.slice(1)||'home';
const [page,setPage]=useState(route);
useEffect(()=>{
 if(!managementEnabled)return;
 const move=()=>{setPage(route());setMenu(false);setDetailId('');window.scrollTo(0,0)};
 window.addEventListener('hashchange',move);
 return()=>window.removeEventListener('hashchange',move)
},[]);
useEffect(()=>{
 if(managementEnabled&&['events','gateways','machines'].includes(page)){
  const frame=requestAnimationFrame(()=>document.getElementById(page)?.scrollIntoView({block:'start'}));
  return()=>cancelAnimationFrame(frame)
 }
},[page]);
const monitoring=['overview','machines','events','gateways'].includes(page);
if(managementEnabled&&(monitoring||['home','facilities','access','mes','stock','purchases','sales','quality','staff','reports','maintenance','finance'].includes(page))){
 return <Management monitor={monitoring?tenant=><Monitor key={tenant} tenant={tenant} token={token} machines={machines} alarms={alarms} available={alarmsAvailable} fresh={fresh} page={page} history={history} health={gatewayHealth} online={online} stream={streamOnline} label={machineLabel} factory={x=>factoryNames[factoryKey(x)]||x.factory_id} selected={selectedTrendMachine} select={id=>{setFactoryScope('');selectTrendMachine(id)}} reload={()=>{void load();void loadGatewayHealth();void loadAlarms();void loadHistory(trendMachineRef.current)}}/>:undefined} token={token} page={page} machines={machines} alarms={alarms} available={alarmsAvailable}
  online={online} stream={streamOnline} fresh={fresh} exit={onSignOut}
  open={(factory,machine)=>{
    const first=machines.find(m=>m.factory_id===factory);
    if(!first)return;
    changeFactory(factoryKey(first));
    if(machine)selectTrendMachine(machine);
    location.hash='overview'
  }}/>
}
return <div className="shell"><aside className={`sidebar ${menu?'show':''}`}><div className="brand"><div className="brand-mark"><Factory size={21}/></div><div><b>FORGE<span>OS</span></b><small>INDUSTRIAL CLOUD</small></div><button className="side-close" aria-label="Menüyü kapat" onClick={()=>setMenu(false)}>×</button></div><div className="tenant"><div className="tenant-icon">A</div><div><b>{cloudAuthEnabled?'Bulut tenant kapsamı':'Alüminyum Demo A.Ş.'}</b><small>{cloudAuthEnabled?'Yetki kapsamı API oturumundan':'İstanbul · TR'}</small></div><ChevronDown size={15}/></div><nav aria-label="Operasyon navigasyonu">{managementEnabled&&<><a className="nav-item" href="#home"><LayoutDashboard size={17}/>Ana panel</a><a className="nav-item" href="#mes"><Factory size={17}/>Üretim</a><a className="nav-item" href="#stock"><LayoutDashboard size={17}/>Stok ve depo</a><a className="nav-item" href="#purchases"><LayoutDashboard size={17}/>Satın alma</a><a className="nav-item" href="#sales"><LayoutDashboard size={17}/>Satış ve sevkiyat</a><a className="nav-item" href="#access"><ShieldCheck size={17}/>Yetkiler</a></>}<div className="nav-label">OPERASYON</div><a className="nav-item selected" href="#overview" onClick={()=>{setDetailId('');setMenu(false)}}><LayoutDashboard size={17}/><span>Genel Bakış</span></a><a className="nav-item" href="#machines" onClick={()=>{setDetailId('');setMenu(false)}}><Flame size={17}/><span>Fırınlar</span></a><a className="nav-item" href="#gateways" onClick={()=>{setDetailId('');setMenu(false)}}><Radio size={17}/><span>Gateway</span></a><a className="nav-item" href="#events" onClick={()=>{setDetailId('');setMenu(false)}}><AlarmClock size={17}/><span>Son olaylar</span></a><div className="nav-label">BU SÜRÜM</div><div className="nav-note">{simulationControlsEnabled?'Canlı izleme · makine özeti · simülatör kontrolleri':'Canlı izleme · fırın geçmişi · alarmlar'}</div><div className="nav-label">YOL HARİTASI</div><div className="nav-note">Diğer modüller için Ana paneli açın.</div></nav><div className="sidebar-bottom"><div className="security"><ShieldCheck size={16}/><div><b>Güvenli izleme</b><small>Salt okunur bağlantı</small></div></div><div className="profile"><div className="avatar">YK</div><div><b>{cloudAuthEnabled?'Oturum kullanıcısı':'Demo kullanıcı'}</b><small>{cloudAuthEnabled?'Yetkiler API tarafından belirlenir':'Demo · İzleyici'}</small></div>{cloudAuthEnabled&&<button className="profile-logout" onClick={onSignOut} title="Çıkış"><LogOut size={15}/></button>}</div><div className="version">ForgeOS v0.1.0 <span>{cloudAuthEnabled?'BULUT':'DEMO'}</span></div></div></aside>{menu&&<button className="mobile-backdrop" aria-label="Menüyü kapat" onClick={()=>setMenu(false)}/>}
<main className="main"><header className="topbar"><div className="top-left">{managementEnabled&&<a className="mg-back" href="#home"><LayoutDashboard size={16}/>Ana panel</a>}<button className="mobile-menu" aria-label="Menüyü aç" aria-expanded={menu} onClick={()=>setMenu(!menu)}><Menu/></button><div className="crumb">Operasyon <span>/</span> <b>{detailId?'Makine detayı':'Genel Bakış'}</b></div></div><div className="top-right"><div className="connection"><i className={online?'dot green':'dot red'}/>{online?'API erişilebilir':'API bağlantısı yok'}</div><div className="connection" data-testid="stream-status"><i className={streamOnline?'dot green':'dot amber'}/>{streamOnline?'Canlı bağlantı açık':'Canlı bağlantı yok · API yedeği'}</div><button className="icon-button" title="Yenile" onClick={load}><RotateCw size={17}/></button><button className="icon-button notification" title="Bildirimler" onClick={()=>{setDetailId('');requestAnimationFrame(()=>document.getElementById('events')?.scrollIntoView({behavior:'smooth'}))}}><Bell size={17}/>{alarmsAvailable&&activeAlarms.length>0&&<i/>}</button><div className="user-mini">YK</div></div></header>
{detailId&&<div className="content">{detailMachine?<MachineDetail key={detailMachine.machine_id} machine={detailMachine} token={token} name={machineLabel(detailMachine)} factoryName={factoryNames[factoryKey(detailMachine)]||detailMachine.factory_id} fresh={fresh(detailMachine)} onBack={()=>setDetailId('')}/>:<section className="panel"><p>Makine artık görünür kapsamda değil.</p><button className="button button-primary" onClick={()=>setDetailId('')}>Genel bakışa dön</button></section>}</div>}
<div className="content" id="overview" hidden={Boolean(detailId)}><div className="page-head"><div><div className="eyebrow">{clock.toLocaleDateString('tr-TR',{weekday:'long',day:'2-digit',month:'long',year:'numeric',timeZone:'Europe/Istanbul'}).toLocaleUpperCase('tr-TR')} <span>•</span> {clock.toLocaleTimeString('tr-TR',{hour:'2-digit',minute:'2-digit',second:'2-digit',timeZone:'Europe/Istanbul'})} TRT</div><h1>Operasyon Merkezi</h1><p>{cloudAuthEnabled?'Yetkili tenant API kapsamındaki makine durumları ve veri akışı.':'Sanal tesis telemetrisi, makine durumları ve veri akışı izleme.'}</p></div><div className="head-actions"><span className="date-range">Canlı operasyon görünümü</span><button className="button button-primary" onClick={()=>{void load();void loadAlarms();void loadGatewayHealth();void loadFactories();void loadHistory(trendMachineRef.current)}}><RotateCw size={15}/> Verileri yenile</button></div></div>
<div className="notice"><span className="sim-icon"><Activity size={14}/></span><span><b>{cloudAuthEnabled?'Test fabrikası · Sanal fırınlar':'Simülasyon ortamı'}</b> {cloudAuthEnabled?'Sıcaklıklar simülasyondan gelir. Eski kayıtlar ayrı işaretlenir.':'Bu panelde gösterilen ölçümler sanal OPC UA simülatöründen gelir, gerçek üretim verisi değildir.'}</span>{simulationControlsEnabled&&<button className="sim-control-button" onClick={()=>{const open=!simulatorOpen;setSimulatorOpen(open);if(open)refreshSimulator()}}>Simülatörü yönet</button>}<span className="notice-live"><i className="dot amber"/> {freshCount>0?'GÜNCEL VERİ VAR':'GÜNCEL VERİ YOK'}</span></div>
{simulationControlsEnabled&&simulatorOpen&&<section className="panel simulator-panel"><div className="panel-head"><div><h2>İzole simülatör kontrolleri</h2><p>Yalnızca sanal fırınları etkiler. Uygula seçili fırının test alarmlarını sıfırlar.</p></div><button className="text-link" onClick={refreshSimulator}>Durumu yenile</button></div>{simError&&<div className="sim-error">Simülatör bağlantı hatası: {simError}</div>}<div className="sim-controls">{simulatorMachines.map((m:any)=><div className="sim-control-row" key={m.machine_id}><div><b>{names[m.machine_id]||m.machine_id}</b><small>{m.values?.temperature_actual??'—'} °C · {m.state} · {m.source}</small></div><select value={simScenarios[m.machine_id]||m.state} onChange={e=>setSimScenarios({...simScenarios,[m.machine_id]:e.target.value})}><option>OFF</option><option>HEATING</option><option>HOLDING</option><option>PRODUCTION</option><option>COOLING</option><option>FAULT</option><option>MAINTENANCE</option></select><input aria-label="Simüle hedef sıcaklık" type="number" placeholder="Hedef °C" value={simTargets[m.machine_id]||''} onChange={e=>setSimTargets({...simTargets,[m.machine_id]:e.target.value})}/><button className="button button-primary" onClick={()=>applyScenario(m.machine_id)}>Uygula</button><div className="sim-alarm-actions">
{[['gas_pressure','Gaz basıncı'],['motor_fault','Motor arızası'],['high_temperature','Yüksek sıcaklık']].map(([event,label])=>{
  const active=Boolean(m.values?.[event+'_alarm']);
  return <button key={event} className="button button-quiet" aria-pressed={active}
    aria-label={`${names[m.machine_id]||m.machine_id} · ${label} alarmını ${active?'kapat':'başlat'}`}
    onClick={()=>triggerSimulationEvent(m.machine_id,event,!active)}>{label} {active?'· Kapat':'· Başlat'}</button>
})}</div></div>)}</div></section>}
<section className="scope-toolbar" aria-label="Tesis kapsamı">
 <div><span className="scope-kicker">İZLEME KAPSAMI</span><label htmlFor="factory-scope">Fabrika</label></div>
 <select id="factory-scope" value={factoryScope} onChange={e=>changeFactory(e.target.value)}>
  <option value="">Tüm görülebilir fabrikalar</option>
  {factoryOptions.map(([key,label])=><option key={key} value={key}>{label}</option>)}
  {factoryScope&&!factoryOptions.some(([key])=>key===factoryScope)&&<option value={factoryScope}>Seçili tesis · veri yok</option>}
 </select>
 <span className="scope-description">{factoryOptions.length} telemetri kapsamı · {scopedMachines.length} makine</span>
</section>
<div className="stat-grid"><Stat icon={<Factory/>} label="TESİS" value={String(new Set(scopedMachines.map(factoryKey)).size).padStart(2,'0')} sub={cloudAuthEnabled?'API kapsamındaki fabrikalar':'Demo fabrika'} color="blue"/><Stat icon={<Activity/>} label="MAKİNE" value={String(scopedMachines.length).padStart(2,'0')} sub={`${active} brülör aktif · ${scopedMachines.length-freshCount} güncel/geçerli veri yok`} color="mint"/><Stat icon={<AlarmClock/>} label="AKTİF ALARM" value={alarmsAvailable?String(activeAlarms.length).padStart(2,'0'):'—'} sub={!alarmsAvailable?'Alarm verisi doğrulanamadı':activeAlarms.length?'İnceleme gerekiyor':'Aktif alarm yok'} color={activeAlarms.length||!alarmsAvailable?'orange':'mint'}/><Stat icon={<Zap/>} label="GÜNCEL VERİ" value={String(freshCount).padStart(2,'0')} sub={`${scopedMachines.length-freshCount} makine güncel değil`} color="violet"/></div>
<div className="main-grid"><section id="temperature-trend" className="panel chart-panel"><div className="panel-head"><div><h2>Sıcaklık trendi</h2><p>{selectedMachine?machineLabel(selectedMachine):selectedTrendMachine} · Ölçülen ve hedef sıcaklık · {selectedMachine?(fresh(selectedMachine)?'Güncel': 'Güncel/geçerli veri yok'):'Makine bekleniyor'}</p></div><select aria-label="Trend makinesi" className="select-small" value={selectedTrendMachine} onChange={e=>selectTrendMachine(e.target.value)}>{!scopedMachines.length&&<option value="">Makine yok</option>}{scopedMachines.map(m=><option key={m.machine_id} value={m.machine_id}>{machineLabel(m)}</option>)}</select></div><div className="chart-legend"><span><i className="legend-dot actual"/>Ölçülen sıcaklık <b>{selectedReading?.temp??'—'}°C</b></span><span><i className="legend-dot target"/>Hedef sıcaklık <b>{selectedReading?.target??'—'}°C</b></span></div><div className="chart-area">{!chart.length&&<div className="chart-empty">Henüz telemetri yok. Gerçek OPC UA gateway verisi beklenecek.</div>}<ResponsiveContainer width="100%" height="100%"><AreaChart data={chart} margin={{top:8,right:8,left:-20,bottom:0}}><defs><linearGradient id="tempFill" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stopColor="#1dc6a3" stopOpacity={0.2}/><stop offset="95%" stopColor="#1dc6a3" stopOpacity={0}/></linearGradient></defs><CartesianGrid stroke="#263541" strokeDasharray="3 5" vertical={false}/><XAxis dataKey="time" tick={{fill:'#71808c',fontSize:11}} tickLine={false} axisLine={false}/><YAxis domain={['dataMin - 60','dataMax + 60']} tick={{fill:'#71808c',fontSize:11}} tickLine={false} axisLine={false}/><Tooltip contentStyle={{background:'#17232d',border:'1px solid #2a3b48',borderRadius:8,color:'#e5edf2'}}/><Area type="monotone" dataKey="actual" stroke="#22c7a5" strokeWidth={2.5} fill="url(#tempFill)" connectNulls={false} name="Ölçülen"/><Area type="monotone" dataKey="target" stroke="#edaa55" strokeWidth={1.8} strokeDasharray="5 5" fill="none" connectNulls={false} name="Hedef"/></AreaChart></ResponsiveContainer></div><div className="chart-foot"><span><i className={`dot ${chart.length?'green':'gray'}`}/> {chart.length?`${chart.length} saklanmış ölçüm`:'Geçmiş ölçüm yok'}</span><span className="chart-source">Kaynak timestamp · {selectedMachine?.source||'kaynak bekleniyor'}</span></div></section>
<section id="machines" className="panel status-panel"><div className="panel-head"><div><h2>Üretim durumu</h2><p>Seçili kapsamdaki fırınlar · salt okunur</p></div><span className="event-count">{visibleMachines.length} / {scopedMachines.length} makine</span></div>
 <div className="machine-filters">
  <div className="search machine-search"><Search size={16}/><input aria-label="Makine ara" value={searchText} onChange={e=>setSearchText(e.target.value)} placeholder="Makine veya tesis ara..."/></div>
  <select aria-label="Makine durum filtresi" className="select-small" value={statusFilter} onChange={e=>setStatusFilter(e.target.value)}>
   <option value="all">Tüm durumlar</option><option value="fresh">Güncel veri</option><option value="active">Brülör aktif</option><option value="fault">Arıza</option><option value="stale">Eski veri</option><option value="quality">Kalite sorunu</option><option value="missing">Veri yok</option>
  </select>
 </div>
 <div className="machine-list">{visibleMachines.map((m,i)=>{
  const val=usable(m);const isFresh=fresh(m);const bad=m.quality!=='GOOD';const state=!val?'VERİ BEKLENİYOR':bad?'VERİ KALİTESİ · '+m.quality:!isFresh?'ESKİ / GEÇERSİZ ZAMAN · '+stateLabel(m.values.machine_state):m.values.machine_state==null?'GÜNCEL':stateLabel(m.values.machine_state);
  const temp=finiteReading(m.values.temperature_actual)&&val&&!bad?m.values.temperature_actual:undefined;
  const target=finiteReading(m.values.temperature_target)&&val&&!bad?m.values.temperature_target:undefined;
  const delta=temp!==undefined&&target!==undefined?temp-target:undefined;
  const age=val?Math.max(0,Math.floor((clock.getTime()-sourceTime(m))/1000)):undefined;
  return <article className={`machine-row machine-card ${selectedTrendMachine===m.machine_id?'machine-selected':''}`} key={m.machine_id}>
   <div className="machine-card-head"><div className={`machine-icon mi-${i%3}`}><Flame size={18}/></div><div className="machine-info"><b>{machineLabel(m)}</b><small title={m.factory_id}>{factoryNames[factoryKey(m)]||m.factory_id}</small></div><span className={`machine-state ${isFresh?'state-good':'state-unknown'}`}><i className={`dot ${isFresh?'green':val?'amber':'gray'}`}/>{state}</span></div>
   <div className="machine-metrics"><div className="machine-reading"><span>{isFresh?'Ölçülen':'Son geçerli ölçüm'}</span><b>{temp===undefined?'—':temp.toFixed(1)}<small>°C</small></b></div><div className="machine-reading"><span>Hedef</span><b>{target===undefined?'—':target.toFixed(1)}<small>°C</small></b></div><div className="machine-reading"><span>Fark</span><b>{delta===undefined?'—':(delta>0?'+':'')+delta.toFixed(1)}<small>°C</small></b></div></div>
   <div className="machine-card-foot"><span>{isFresh?(m.values.burner_active===true?'Brülör aktif':m.values.burner_active===false?'Brülör kapalı':'Brülör bilinmiyor'):'Güncel brülör bilgisi yok'} · {age===undefined?'Veri yok':!isFresh?'Son veri '+age+' sn':'Veri yaşı '+age+' sn'}</span><button className="text-link trend-button" aria-label={machineLabel(m)+' trendini göster'} aria-pressed={selectedTrendMachine===m.machine_id} onClick={()=>{selectTrendMachine(m.machine_id);document.getElementById('temperature-trend')?.scrollIntoView({behavior:'smooth',block:'nearest'})}}>Trendi göster <ArrowUpRight size={14}/></button><button className="text-link trend-button" aria-label={machineLabel(m)+' detayını aç'} onClick={()=>{setDetailId(m.machine_id);window.scrollTo(0,0)}}>Detaylar <ArrowUpRight size={14}/></button></div>
  </article>
 })}{!visibleMachines.length&&<div className="empty-events">Eşleşen makine bulunamadı. <button className="text-link" onClick={()=>{setStatusFilter('all');setSearchText('')}}>Filtreleri temizle</button></div>}</div>
</section></div>
<div className="bottom-grid"><section id="gateways" className="panel gateway-panel"><div className="panel-head"><div><h2>Son gateway telemetrisi</h2><p>Veri tazeliği · makine kaynak zamanına göre</p></div><span className={`status-pill ${gatewayFresh?'pill-green':'pill-red'}`}><i className="dot"/>{gatewayFresh?'GÜNCEL':'VERİ ESKİ / YOK'}</span></div><div className="gateway-details"><div className="gateway-visual"><div className="gw-ring"><Radio size={24}/><i/></div></div><div className="gateway-meta"><b>{latest?.gateway_id|| (cloudAuthEnabled?'Gateway verisi bekleniyor':'GW-IST-DEMO-01')}</b><span>Son veri: {latest?.timestamp?new Date(latest.timestamp).toLocaleTimeString('tr-TR',{timeZone:'Europe/Istanbul'}):'henüz alınmadı'} · Veri yaşı: {latestAgeSeconds===undefined?'—':`${latestAgeSeconds} sn`} · Kuyruk: {gatewayStatus?.pending_count??'heartbeat bekleniyor'}{gatewayStatus?` (canlı ${gatewayStatus.details?.live_pending??'—'}, geçmiş ${gatewayStatus.details?.history_pending??'—'}, hata ${gatewayStatus.details?.error_queue??'—'}, engelli ${gatewayStatus.details?.blocked_pending??'—'}, en eski ${gatewayStatus.details?.oldest_pending_age_seconds??'—'} sn)`:''}</span><div className="gw-tags"><span><Wifi size={13}/> Kaynak: {latest?.source||'—'}</span><span><Wifi size={13}/> OPC UA read</span><span><ShieldCheck size={13}/> Salt okunur</span></div></div></div><div className="gateway-foot"><span><i className={`dot ${gatewayFresh?'green':'gray'}`}/> Son telemetri {gatewayFresh?'15 sn içinde':'15 sn’den eski veya yok'}</span><span><i className={`dot ${online?'green':'red'}`}/> API {online?'erişilebilir':'erişilemiyor'}</span></div></section>
<section id="events" className="panel activity-panel"><div className="panel-head"><div><h2>Son olaylar</h2><p>Makine ve alarm hareketleri</p></div><span className="event-count">{alarmsAvailable?scopedAlarms.length:'—'} alarm kaydı</span></div><div className="event-list">{alarmsAvailable&&scopedAlarms.length?scopedAlarms.slice(0,3).map((a,i)=><div className="event-row" key={i}><div className="event-icon warn"><AlarmClock size={15}/></div><div><b>{scopedMachines.find(m=>m.machine_id===a.machine_id)?.machine_name||names[a.machine_id]||a.machine_id} · {a.title||a.alarm_code||'Alarm'} · {a.status==='active'?'Aktif':a.status==='ended'?'Sona erdi':a.status||'Bilinmiyor'}</b><small>{new Date(a.timestamp).toLocaleString('tr-TR',{timeZone:'Europe/Istanbul'})} · {a.source==='simulation'?'Simülasyon':a.source||'Kaynak bilinmiyor'}</small></div><span className="event-level">{a.severity||'—'}</span></div>):<div className="empty-events"><div className="empty-check"><ShieldCheck size={20}/></div><div><b>{alarmsAvailable?'Yeni olay bulunmuyor':'Alarm verisi doğrulanamadı'}</b><small>{alarmsAvailable?'Seçili kapsamdaki son alarmlar burada gösterilir.':'API bağlantısını kontrol edin.'}</small></div></div>}</div></section></div>
<footer><span>© 2026 ForgeOS Industrial Cloud</span><span><i className={online?'dot green':'dot red'}/> API {online?'sağlıklı':'erişilemiyor'} <span className="foot-sep">·</span> Tüm saatler Europe/Istanbul</span></footer></div></main>{managementEnabled&&<OperationNav/>}</div>}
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
