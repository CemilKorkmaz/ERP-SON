"""Production GUI: the packaged CLI is the only authority for validation and runtime."""
from __future__ import annotations

import json
import os
from pathlib import Path
import queue
import subprocess
import threading
import time
import tkinter as tk
from tkinter import ttk, filedialog
import uuid

FLAGS = getattr(subprocess, "CREATE_NO_WINDOW", 0)
FIELDS = [
    ("tenant_id", "Şirket kimliği"), ("factory_id", "Fabrika kimliği"),
    ("gateway_id", "Gateway kimliği"), ("endpoint", "OPC UA adresi"),
    ("backend_url", "HTTPS API adresi"), ("application_uri", "İstemci uygulama URN"),
    ("client_certificate", "İstemci sertifikası"), ("client_private_key", "İstemci özel anahtar dosyası"),
    ("server_certificate", "PLC sunucu sertifikası"), ("https_ca_file", "HTTPS CA (boş: genel CA)"),
    ("poll_interval_seconds", "Okuma aralığı (sn)"),
]
CERT_FIELDS = {"client_certificate", "client_private_key", "server_certificate", "https_ca_file"}
DEFAULT = {"endpoint": "", "backend_url": "",
           "application_uri": "urn:forgeos:gateway", "poll_interval_seconds": 2,
           "machines": [{"machine_id": "", "tags": [{"name": "temperature_actual", "node_id": ""}]}]}


class ProductionApp:
    def __init__(self, root, worker, folder):
        self.root, self.worker, self.folder = root, worker, folder
        self.config = folder / "commissioning.json"
        self.data = folder / "production-data"
        self.events = queue.Queue()
        self.process = None
        self.reader = None
        self.busy = False
        self.closing = False
        self.stop_file = None
        self.stop_verified = False
        self.last_exit = None
        self.metrics = None
        self.metrics_at = 0
        self.test_passed = False
        self.last_saved = None
        self.controls = []
        self.vars = {}
        root.title("ForgeOS Gateway | ÜRETİM PROFİLİ")
        root.geometry("980x790")
        root.minsize(820, 650)
        frame = ttk.Frame(root, padding=12)
        frame.pack(fill="both", expand=True)
        ttk.Label(frame, text="ForgeOS Gateway — üretim modu", font=("Segoe UI", 19, "bold")).pack(anchor="w")
        ttk.Label(frame, text="Saha kabulü yapılmadı · Salt okunur PLC · Şifreli OPC UA + HTTPS").pack(anchor="w")
        ttk.Label(frame, text=str(folder), wraplength=900).pack(anchor="w", pady=(0, 8))
        settings = ttk.LabelFrame(frame, text="Bağlantı ve cihaz kimliği", padding=8)
        settings.pack(fill="x")
        settings.columnconfigure(1, weight=1)
        profile = json.loads(self.config.read_text(encoding="utf-8")) if self.config.exists() else DEFAULT
        for i, (key, label) in enumerate(FIELDS):
            value = profile.get(key)
            var = tk.StringVar(value="" if value is None else str(value))
            self.vars[key] = var
            ttk.Label(settings, text=label).grid(row=i, column=0, sticky="w", padx=(0,8))
            entry = ttk.Entry(settings, textvariable=var)
            entry.grid(row=i, column=1, sticky="ew", pady=1)
            self.controls.append(entry)
            var.trace_add("write", self.invalidate)
            if key in CERT_FIELDS:
                btn = ttk.Button(settings, text="Seç…", command=lambda k=key: self.pick(k))
                btn.grid(row=i,column=2,padx=(5,0))
                self.controls.append(btn)
        ttk.Label(frame, text="Makine ve tag eşleştirmeleri (JSON; ERP'deki makine kimlikleriyle aynı olmalı)").pack(anchor="w", pady=(8,2))
        self.mapping = tk.Text(frame, height=6, wrap="none", undo=True)
        self.mapping.insert("1.0", json.dumps(profile.get("machines", []), ensure_ascii=True, indent=2))
        self.mapping.pack(fill="both", expand=True)
        self.controls.append(self.mapping)
        self.mapping.edit_modified(False)
        self.mapping.bind("<<Modified>>", self.mapping_changed)
        actions = ttk.Frame(frame)
        actions.pack(fill="x", pady=8)
        ttk.Label(actions, text="Gateway token").pack(side="left")
        self.token = tk.StringVar()
        entry = ttk.Entry(actions, textvariable=self.token, show="*", width=25)
        entry.pack(side="left", padx=5)
        self.controls.append(entry)
        self.token.trace_add("write", self.invalidate)
        credentials = ttk.Frame(frame)
        credentials.pack(fill="x", before=actions)
        self.use_stored = tk.BooleanVar(value=False)
        self.use_stored.trace_add("write", self.invalidate)
        self.stored_status = tk.StringVar(value="Kayıtlı token kontrol edilmedi")
        self.stored_check = ttk.Checkbutton(credentials,text="Windows'ta kayıtlı token'ı kullan",variable=self.use_stored)
        self.stored_check.pack(side="left")
        self.store_btn = ttk.Button(credentials,text="Token'ı güvenli sakla",command=self.store_token)
        self.delete_btn = ttk.Button(credentials,text="Kayıtlı token'ı sil",command=self.delete_token)
        for button in (self.store_btn,self.delete_btn):
            button.pack(side="left",padx=3)
        ttk.Label(credentials,textvariable=self.stored_status).pack(side="left",padx=5)
        self.controls.extend((self.stored_check,self.store_btn,self.delete_btn))
        self.save_btn = ttk.Button(actions, text="Kaydet", command=self.save)
        self.test_btn = ttk.Button(actions, text="Bağlantıyı test et", command=self.test)
        self.start_btn = ttk.Button(actions, text="Başlat", command=self.start)
        self.stop_btn = ttk.Button(actions, text="Durdur", command=self.stop, state="disabled")
        for b in (self.save_btn, self.test_btn, self.start_btn, self.stop_btn):
            b.pack(side="left", padx=3)
        self.status = tk.StringVar(value="Durduruldu — profil kaydedilmeli")
        self.connection_status = tk.StringVar(value="Bağlantı testi yapılmadı")
        ttk.Label(frame,textvariable=self.status,wraplength=900).pack(anchor="w")
        ttk.Label(frame,textvariable=self.connection_status,wraplength=900).pack(anchor="w")
        panel = ttk.LabelFrame(frame,text="Gateway ölçümleri (son 25 sn içinde)",padding=8)
        panel.pack(fill="x", pady=6)
        self.labels = {}
        for i,(key,label) in enumerate([("opc","OPC UA"),("ack","Onaylanan / oturum"),
                ("pending","Bekleyen"),("errors","Hata kuyruğu"),("read","Son okuma UTC")]):
            var = tk.StringVar(value="—")
            self.labels[key] = var
            ttk.Label(panel,text=label).grid(row=i//2,column=2*(i%2),sticky="w",padx=(0,8))
            ttk.Label(panel,textvariable=var).grid(row=i//2,column=2*(i%2)+1,sticky="w",padx=(0,14))
        ttk.Label(frame,text="İsteğe bağlı token saklama: Windows DPAPI, yalnızca aynı kullanıcı ve profil. ERP ekranı ayrı web panelidir.").pack(anchor="w")
        root.protocol("WM_DELETE_WINDOW",self.close)
        root.after(200,self.tick)
        self.refresh_credential()

    def invalidate(self,*_):
        self.test_passed = False
        if hasattr(self,"connection_status"):
            self.connection_status.set("Bağlantı testi güncel değil")

    def mapping_changed(self,_):
        if self.mapping.edit_modified():
            self.mapping.edit_modified(False)
            self.invalidate()

    def pick(self,key):
        name = filedialog.askopenfilename(parent=self.root)
        if name:
            self.vars[key].set(name)

    def payload(self):
        data = {key:var.get().strip() for key,var in self.vars.items()}
        data["poll_interval_seconds"] = int(data["poll_interval_seconds"])
        data["https_ca_file"] = data["https_ca_file"] or None
        data["machines"] = json.loads(self.mapping.get("1.0","end-1c"))
        return json.dumps(data,ensure_ascii=True,sort_keys=True)

    def cmd(self, name, text=None, timeout=30, stored=False):
        args=[str(self.worker),name,"--config",str(self.config)]
        if stored: args.append("--stored-token")
        return subprocess.run(args,
                              input=text if text is not None else "",capture_output=True,
                              encoding="utf-8",errors="replace",timeout=timeout,
                              cwd=self.folder,creationflags=FLAGS)

    def save(self):
        if self.busy or self.process is not None or self.closing:
            return False
        try:
            raw = self.payload()
            result = self.cmd("save-production-profile",raw)
            if result.returncode != 0:
                raise ValueError("Invalid profile")
            self.last_saved = raw
            self.invalidate()
            self.status.set("Profil doğrulandı ve kaydedildi")
            self.refresh_credential()
            return True
        except (ValueError,OSError,subprocess.TimeoutExpired):
            self.status.set("Kaydedilemedi: alanları, sertifikaları ve mevcut veri kuyruğu profilini kontrol et.")
            return False

    def refresh_credential(self):
        try:
            result=self.cmd("credential-status",timeout=10)
            status=json.loads(result.stdout.strip().splitlines()[-1])["status"] if result.returncode==0 else "error"
        except (ValueError,OSError,IndexError,KeyError,subprocess.TimeoutExpired):
            status="error"
        self.stored_status.set({"available":"Kayıtlı (DPAPI)","missing":"Kayıtlı token yok"}.get(status,"Kayıtlı token kullanılamıyor"))
        return status

    def store_token(self):
        if self.busy or self.process is not None or self.closing or not self.prepared():
            self.status.set("Önce güncel profili kaydet.")
            return
        token=self.credential(manual=True)
        if token is None: return
        self.busy=True
        self.toggle()
        self.status.set("Token yetkisi doğrulanıyor…")
        def task():
            try:
                result=self.cmd("credential-store",token+"\n",timeout=20)
                passed=result.returncode==0
            except (OSError,subprocess.TimeoutExpired):
                passed=False
            self.events.put(("stored",passed))
        threading.Thread(target=task,daemon=True).start()

    def delete_token(self):
        if self.busy or self.process is not None or self.closing:
            return
        try:
            result=self.cmd("credential-delete",timeout=10)
            if result.returncode!=0: raise ValueError("Delete failed")
            self.use_stored.set(False)
            self.invalidate()
            self.status.set("Yerel kayıtlı token silindi; sunucu yetkisi değişmedi.")
        except (ValueError,OSError,subprocess.TimeoutExpired):
            self.status.set("Token silinemedi.")
        self.refresh_credential()

    def credential(self,manual=False):
        if not manual and self.use_stored.get():
            if self.refresh_credential()!="available":
                self.status.set("Kayıtlı token bu profil için kullanılamıyor.")
                return None
            return ""
        token = self.token.get()
        if not 1 <= len(token) <= 1024 or not token.isascii() or any(not 33 <= ord(c) <= 126 for c in token):
            self.status.set("Geçerli Gateway token'ı girilmeli.")
            return None
        return token

    def prepared(self):
        try:
            return self.last_saved is not None and self.payload() == self.last_saved and (
                json.loads(self.config.read_text(encoding="utf-8")) == json.loads(self.last_saved))
        except (ValueError,OSError):
            return False

    def toggle(self):
        active = self.busy or self.process is not None or self.closing
        for c in self.controls:
            c.configure(state="disabled" if active else "normal")
        for c in (self.save_btn,self.test_btn,self.start_btn):
            c.configure(state="disabled" if active else "normal")
        self.stop_btn.configure(state="normal" if self.process is not None and not self.stop_file.exists() else "disabled")

    def test(self):
        if self.busy or self.process is not None or self.closing:
            return
        token = self.credential()
        if token is None or not self.prepared():
            if token is not None:
                self.status.set("Önce güncel profili kaydet.")
            return
        stored=self.use_stored.get()
        self.busy = True
        self.invalidate()
        self.status.set("Şifreli PLC ve Gateway yetkisi test ediliyor…")
        self.toggle()
        def task():
            passed = False
            try:
                a = self.cmd("commissioning-preflight",timeout=85)
                b = self.cmd("commissioning-auth",None if stored else token+"\n",timeout=20,stored=stored) if a.returncode==0 else None
                passed = bool(b is not None and b.returncode==0)
            except (OSError,subprocess.TimeoutExpired):
                pass
            self.events.put(("test",passed))
        threading.Thread(target=task,daemon=True).start()

    def start(self):
        if self.busy or self.process is not None or self.closing:
            return
        token = self.credential()
        if token is None or not self.prepared() or not self.test_passed:
            if token is not None:
                self.status.set("Önce güncel profili kaydet ve bağlantı testini tamamla.")
            return
        self.stop_file = self.data / ("stop-"+uuid.uuid4().hex+".request")
        self.stop_verified = False
        self.last_exit = None
        self.metrics = None
        self.metrics_at = 0
        try:
            args=[str(self.worker),"run-production","--config",str(self.config),"--stop-file",str(self.stop_file)]
            stored=self.use_stored.get()
            if stored: args.append("--stored-token")
            self.process = subprocess.Popen(args,cwd=self.folder,stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,stderr=subprocess.STDOUT,encoding="utf-8",
                errors="replace",creationflags=FLAGS)
            self.started_at = time.time()
            self.reader = threading.Thread(target=self.read_worker,args=(self.process,),daemon=True)
            self.reader.start()
            try:
                if not stored: self.process.stdin.write(token+"\n")
                self.process.stdin.close()
            except OSError:
                self.process.stdin.close()
        except OSError:
            self.status.set("Gateway başlatılamadı")
            return
        finally:
            self.token.set("")
        self.status.set("Başlatılıyor — yeniden güvenlik kontrolü ve ilk ölçüm bekleniyor")
        self.toggle()

    def read_worker(self, process):
        # Never show raw worker output (which may contain site data).
        with process.stdout:
            for line in process.stdout:
                if " gateway_metrics " in line:
                    try:
                        obj=json.loads(line.split(" gateway_metrics ",1)[1])
                        if isinstance(obj,dict) and type(obj.get("opcua_connected")) is bool:
                            self.events.put(("metrics",obj))
                    except ValueError:
                        pass

    def stop(self):
        if self.process is not None and self.process.poll() is None:
            try:
                self.stop_file.touch(exist_ok=True)
                self.status.set("Güvenli kapanış bekleniyor")
                self.toggle()
            except OSError:
                self.status.set("Durdurma isteği yazılamadı; işlem zorla kapatılmadı")

    def check_exit(self):
        if self.process is None or self.process.poll() is None or (self.reader and self.reader.is_alive()):
            return
        self.last_exit = self.process.returncode
        status_file=self.data/"shutdown.json"
        try:
            obj=json.loads(status_file.read_text(encoding="utf-8"))
            self.stop_verified = (self.last_exit==0 and self.stop_file.exists()
                and status_file.stat().st_mtime >= self.started_at
                and obj["shutdown_reason"]=="external_stop"
                and obj["shutdown_stages"]["sqlite_closed"]["completed"] is True
                and obj["shutdown_stages"]["default_executor_shutdown"]["completed"] is True)
        except (ValueError,OSError,KeyError,TypeError):
            self.stop_verified=False
        self.process=None
        self.metrics=None
        self.status.set("Güvenli kapatıldı — kuyruk korundu" if self.stop_verified else
                        f"İşlem sonlandı ({self.last_exit}); güvenli kapanış doğrulanmadı")
        self.invalidate()
        if self.stop_file:
            try: self.stop_file.unlink(missing_ok=True)
            except OSError: pass
        self.toggle()

    def tick(self):
        while True:
            try: kind,value=self.events.get_nowait()
            except queue.Empty: break
            if kind=="test":
                self.busy=False
                self.test_passed=value and self.prepared()
                self.connection_status.set("PLC ve Gateway yetkisi doğrulandı" if self.test_passed else "Bağlantı/yetki testi başarısız")
                self.status.set("Test tamamlandı")
                self.toggle()
            elif kind=="stored":
                self.busy=False
                if value:
                    self.token.set("")
                    self.use_stored.set(True)
                self.invalidate()
                self.refresh_credential()
                self.status.set("Token Windows DPAPI ile saklandı" if value else "Token saklanamadı; eski kayıt korunuyor")
                self.toggle()
            elif kind=="metrics":
                self.metrics=value
                self.metrics_at=time.monotonic()
                if self.process is not None and not self.stop_file.exists():
                    self.status.set("Gateway çalışıyor")
        self.check_exit()
        if self.closing and self.process is None and not self.busy:
            self.token.set("")
            self.root.destroy()
            return
        m=self.metrics if self.process is not None and time.monotonic()-self.metrics_at<25 else None
        self.labels["opc"].set(("Bağlı" if m["opcua_connected"] else "Bağlı değil") if m else "—")
        totals=m.get("http_delivery_totals") if m else None
        ack=totals.get("ack") if isinstance(totals,dict) else None
        self.labels["ack"].set(str(ack) if type(ack) is int else "—")
        for label,key in (("pending","pending"),("errors","error_queue"),("read","last_successful_read_at")):
            value=m.get(key) if m else None
            self.labels[label].set(str(value) if value is not None else "—")
        self.root.after(200,self.tick)

    def close(self):
        self.closing=True
        self.stop()
        self.toggle()


def smoke(app, report, token):
    """Only used by CI against a disposable synthetic profile and token."""
    evidence={"passed":False}
    deadline=time.monotonic()+120
    phase="test"
    original=app.config.read_bytes()
    app.vars["poll_interval_seconds"].set("0")
    app.save_btn.invoke()
    evidence["invalid_profile_refused"]=app.config.read_bytes()==original
    app.vars["poll_interval_seconds"].set("2")
    app.save_btn.invoke()
    evidence["saved_profile"]=app.prepared() and json.loads(app.config.read_text(encoding="utf-8"))["poll_interval_seconds"]==2
    saved=app.config.read_bytes()
    original_endpoint=app.vars["endpoint"].get()
    app.vars["endpoint"].set("opc.tcp://127.0.0.1:1/secure/")
    app.save_btn.invoke()
    evidence["bound_profile_change_refused"]=app.config.read_bytes()==saved
    app.vars["endpoint"].set(original_endpoint)
    app.save_btn.invoke()
    app.token.set(token)
    app.store_btn.invoke()
    phase="store"

    def advance():
        nonlocal phase
        if time.monotonic()>deadline and phase not in {"stop","fail"}:
            phase="fail"
            app.stop()
        if phase=="store" and not app.busy:
            evidence["dpapi_stored"]=app.use_stored.get() and app.token.get()=="" and app.refresh_credential()=="available"
            if evidence["dpapi_stored"]:
                app.test_btn.invoke()
                phase="test"
            else: phase="fail"
        if phase=="test" and not app.busy:
            evidence["connection_test"]=app.test_passed
            if app.test_passed:
                app.start_btn.invoke()
                evidence["token_cleared"]=app.token.get()==""
                phase="run"
            else: phase="fail"
        if phase=="run":
            ack=app.labels["ack"].get()
            if app.labels["opc"].get()=="Bağlı" and ack.isdigit() and int(ack)>0:
                evidence["acknowledged"]=int(ack)
                evidence["settings_locked"]=str(app.save_btn["state"])=="disabled"
                app.stop_btn.invoke()
                phase="stop"
            elif app.process is None: phase="fail"
        if phase in {"stop","fail"} and app.process is None and not app.busy:
            evidence["graceful_stop"]=app.stop_verified
            evidence["no_token_in_profile"]=token not in app.config.read_text(encoding="utf-8")
            evidence["passed"]=phase=="stop" and all(evidence.get(k) for k in (
                "invalid_profile_refused","saved_profile","bound_profile_change_refused","dpapi_stored","connection_test","token_cleared",
                "acknowledged","settings_locked","graceful_stop","no_token_in_profile"))
            report.write_text(json.dumps(evidence),encoding="utf-8")
            app.close()
            return
        app.root.after(250,advance)
    app.root.after(250,advance)
