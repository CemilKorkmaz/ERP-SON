import os,sys,time,json,subprocess,socket,urllib.request,sqlite3,uuid,traceback
from pathlib import Path
root=Path(__file__).resolve().parent
sys.path[:0]=[str(root/'site'),str(root/'py/deps')]
import psutil
import http.client
data=Path(r'C:\ProgramData\ForgeOSBootPilot')
worker=Path(r'C:\Program Files\ForgeOS Gateway\ForgeOS-Gateway.exe')
node=Path(r'C:\Program Files\nodejs\node.exe')
host='127.0.0.1'
mode=sys.argv[1]
if mode in ('backend','simulator'):
    import uvicorn
    uvicorn.run('app.main:app' if mode=='backend' else 'simulator.app:app',host=host,port=int(sys.argv[2]),access_log=False)
    raise SystemExit
assert mode in ('probe','boot')
probe=mode=='probe'
work=data/'probe' if probe else data/'runtime'
work.mkdir(exist_ok=True)
os.chdir(work)
stop=data/'stop.request'
marker=work/('stop-'+uuid.uuid4().hex+'.request')
cfg=data/'runtime/config.json'
offset=10000 if probe else 0
ua,api,sim,web=[n+offset for n in (4840,8000,8001,5173)]
db=work/'erp.db'
env={k:v for k,v in os.environ.items() if k.upper() in ('SYSTEMROOT','WINDIR','PROGRAMFILES','PROGRAMDATA','LOCALAPPDATA','USERPROFILE','COMSPEC','SYSTEMDRIVE','NUMBER_OF_PROCESSORS','PROCESSOR_ARCHITECTURE','OS')}
env.update(PYTHONUNBUFFERED='1',PATH=r'C:\Windows\System32;C:\Windows',TEMP=str(work),TMP=str(work),APP_ENV='local',DATABASE_URL='sqlite:///'+db.as_posix(),GATEWAY_TOKEN='demo-gateway-token',OPCUA_ENDPOINT=f'opc.tcp://{host}:{ua}/freeopcua/server/',SIM_CONTROL_ENABLED='true',MQTT_INGESTION_ENABLED='false',NO_PROXY='localhost,127.0.0.1',BACKEND_PORT=str(api),SIM_PORT=str(sim))
children={}
def log(msg):
    with (work/'boot.log').open('a',encoding='utf8') as f:print(time.strftime('%Y-%m-%d %H:%M:%S'),msg,file=f)
def state(stage,**kwargs):
    info=dict(stage=stage,epoch=time.time(),pids={k:p.pid for k,p in children.items() if k != 'web'},web_status='web-status.json',**kwargs)
    tmp=work/'status.tmp'
    tmp.write_text(json.dumps(info),encoding='utf8')
    tmp.replace(work/'status.json')
    log(info)
def launch(name,args,cwd=work):
    with (work/(name+'.log')).open('ab') as out:
        children[name]=subprocess.Popen([str(x) for x in args],env=env,cwd=cwd,stdin=subprocess.DEVNULL,stdout=out,stderr=subprocess.STDOUT,creationflags=subprocess.CREATE_NO_WINDOW)
class WebMonitor:
    """The web UI is optional for acquisition, including on a cold start."""
    def __init__(self):
        self.next_try = self.started = 0
        self.delay = 1
        self.ready = False
        self.restarts = 0

    def report(self, status, **details):
        proc = children.get('web')
        info = dict(status=status, pid=proc.pid if proc else None,
                    epoch=time.time(), restarts=self.restarts, **details)
        log(info)
        tmp = work / 'web-status.tmp'
        tmp.write_text(json.dumps(info), encoding='utf8')
        tmp.replace(work / 'web-status.json')

    def retry(self, reason):
        self.ready = False
        self.next_try = time.monotonic() + self.delay
        pause = self.delay
        self.delay = min(30, self.delay * 2)
        self.restarts += 1
        self.report('backoff', reason=reason, seconds=pause)

    def tick(self):
        now = time.monotonic()
        proc = children.get('web')
        if proc and proc.poll() is not None:
            del children['web']
            self.retry('exit ' + str(proc.returncode))
            return
        if now < self.next_try or stop.exists():
            return
        if not proc:
            try:
                launch('web', [node, root/'panel.cjs', web], root/'panel')
            except OSError as exc:
                self.retry(type(exc).__name__)
                return
            self.started = now
            self.report('starting')
            return
        self.next_try = now + 3
        try:
            with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
                    f'http://{host}:{web}/', timeout=0.5) as page:
                ok = b'id="root"' in page.read()
        except (OSError, http.client.HTTPException):
            ok = False
        if not ok:
            if self.ready:
                self.ready = False
                self.report('unhealthy')
            self.healthy_since = None
            if now - self.started > 15:
                proc.terminate()
            return
        if not self.ready:
            self.ready = True
            self.healthy_since = now
            self.report('ready')
        if now - self.healthy_since > 60:
            self.delay = 1

monitor = WebMonitor()

def check():
    try:
        monitor.tick()
    except Exception:
        # A Windows file lock on the UI status file must not interrupt ingestion.
        monitor.next_try = time.monotonic() + 5
        log(traceback.format_exc())
    for n,p in children.items():
        if n != "web" and p.poll() is not None:raise RuntimeError(n+' exited '+str(p.returncode))
def request(port,path):
    req=urllib.request.Request(f'http://{host}:{port}'+path,headers={'Authorization':'Bearer demo-viewer-token'})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req,timeout=2) as r:return r.read()
def existing():
    return [p.pid for p in psutil.process_iter(['name']) if (p.info['name'] or '').lower()=='forgeos-gateway.exe']
def cli(*args):
    subprocess.run([str(worker),*args,'--config',str(cfg)],env=env,check=True,timeout=40,stdout=subprocess.DEVNULL)
def main():
    if stop.exists():return
    state('starting',existing=existing())
    if not probe and existing():raise RuntimeError('Gateway already active')
    for port in (api,sim,ua):
        with socket.socket() as sock:sock.bind((host,port))
    if not cfg.exists():
        raise RuntimeError('Test profile missing')
    cli('check-config')
    c=json.loads(cfg.read_text(encoding='utf8'))
    assert c['source']=='simulation' and c['backend_url']=='http://127.0.0.1:8000' and c['endpoint']=='opc.tcp://127.0.0.1:4840/freeopcua/server/' and Path(c['sqlite_path'])==cfg.parent/'gateway.sqlite3'
    if probe:
        with sqlite3.connect((data/'runtime/erp.db').as_uri()+'?mode=ro',uri=True) as src, sqlite3.connect(db) as dst:src.backup(dst)
    with sqlite3.connect(db.as_uri()+'?mode=ro',uri=True) as con:
        baseline=con.execute('select coalesce(max(id),0) from telemetry').fetchone()[0]
        assert con.execute('pragma quick_check').fetchone()[0]=='ok'
    for n,port in [('backend',api),('simulator',sim)]:
        launch(n,[sys.executable,'-I','-B','-S',__file__,n,port])
    deadline=time.monotonic()+100
    while True:
        check()
        if stop.exists():return
        try:
            request(api,'/health');request(sim,'/health')
            with socket.create_connection((host,ua),timeout=1):pass
            if probe:
                assert b'id="root"' in request(web,'/')
                assert len(json.loads(request(web,'/api/machines')))==3
                request(web,'/simulator/health')
            break
        except Exception:
            if time.monotonic()>deadline:raise
            time.sleep(1)
    state('probe_passed' if probe else 'services_ready',ports=[ua,sim,api,web],baseline=baseline,existing=existing())
    if probe or stop.exists():return
    if existing():raise RuntimeError('Gateway already active')
    launch('gateway',[worker,'run','--config',cfg,'--stop-file',marker])
    state('gateway_started',baseline=baseline)
    confirmed=False
    while not stop.exists():
        check()
        if not confirmed:
            with sqlite3.connect(db.as_uri()+'?mode=ro',uri=True) as con:
                names=con.execute("select distinct machine_id from telemetry where id>? and source='simulation' and quality='GOOD'",(baseline,)).fetchall()
            if len(names)==3:
                state('three_good',baseline=baseline,machines=names)
                confirmed=True
        time.sleep(1)
try:
    main()
except BaseException:
    log(traceback.format_exc())
    state('failed')
    raise
finally:
    g=children.get('gateway')
    if g and g.poll() is None:
        marker.touch()
        g.wait(timeout=100)
    for n,p in reversed(list(children.items())):
        if n!='gateway' and p.poll() is None:
            p.terminate()
            p.wait(timeout=10)
    if stop.exists():state('stopped')
