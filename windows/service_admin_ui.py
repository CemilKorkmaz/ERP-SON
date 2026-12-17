"""Turkish administrator UI for the installed SCM service."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import queue
import threading
import tkinter as tk
from tkinter import filedialog, ttk

from windows.service_admin import InstalledService, CERT_FIELDS
from windows.commissioning import read_draft

FIELDS = [
    ("tenant_id","Şirket kimliği"),("factory_id","Fabrika kimliği"),
    ("gateway_id","Gateway kimliği"),("endpoint","PLC OPC UA adresi"),
    ("backend_url","ERP HTTPS API adresi"),("application_uri","İstemci uygulama URN"),
    ("client_certificate","İstemci sertifikası"),("client_private_key","İstemci özel anahtarı"),
    ("server_certificate","PLC sertifikası"),("https_ca_file","HTTPS CA (isteğe bağlı)"),
    ("poll_interval_seconds","Okuma aralığı (sn)"),
]
TAGS = ("temperature_actual","temperature_target","burner_active","gas_total_nm3",
        "energy_total_kwh","machine_state","alarm_active","sensor_quality")


class ServiceApp:
    def __init__(self,root,admin):
        self.root,self.admin=root,admin
        self.events=queue.Queue()
        self.busy=False
        self.saved=admin.read_profile()
        self.controls=[]
        self.vars={}
        self.state=None
        root.title("ForgeOS Gateway | Üretim servis yönetimi")
        root.geometry("1040x760")
        root.minsize(860,680)
        frame=ttk.Frame(root,padding=14)
        frame.pack(fill="both",expand=True)
        ttk.Label(frame,text="ForgeOS Gateway — üretim servisi",font=("Segoe UI",20,"bold")).pack(anchor="w")
        ttk.Label(frame,text="Yönetici modu · Salt okunur PLC · Şifreli OPC UA ve HTTPS").pack(anchor="w")
        self.service_status=tk.StringVar(value="Servis durumu sorgulanıyor…")
        self.status= tk.StringVar(value="Profili kaydet, bağlantıyı doğrula ve servis token'ını tanımla.")
        ttk.Label(frame,textvariable=self.service_status,font=("Segoe UI",11,"bold")).pack(anchor="w",pady=(6,3))
        settings=ttk.LabelFrame(frame,text="1. Fabrika ve bağlantı bilgileri",padding=8)
        settings.pack(fill="x")
        settings.columnconfigure(1,weight=1)
        for i,(key,label) in enumerate(FIELDS):
            var=tk.StringVar()
            self.vars[key]=var
            ttk.Label(settings,text=label).grid(row=i,column=0,sticky="w",padx=(0,8))
            ent=ttk.Entry(settings,textvariable=var)
            ent.grid(row=i,column=1,sticky="ew",pady=1)
            self.controls.append(ent)
            var.trace_add("write",self.changed)
            if key in CERT_FIELDS:
                btn=ttk.Button(settings,text="Dosya seç",command=lambda k=key:self.pick(k))
                btn.grid(row=i,column=2,padx=4)
                self.controls.append(btn)
        mapping=ttk.LabelFrame(frame,text="2. Makine ve OPC UA tag eşleştirmesi",padding=8)
        mapping.pack(fill="both",expand=True,pady=5)
        self.tree=ttk.Treeview(mapping,columns=("machine","tag","node"),show="headings",height=5,selectmode="browse")
        for key,label,width in (("machine","ERP makine kimliği",180),("tag","Tag",220),("node","PLC NodeId",420)):
            self.tree.heading(key,text=label)
            self.tree.column(key,width=width)
        scrollbar=ttk.Scrollbar(mapping,orient="vertical",command=self.tree.yview)
        self.tree.configure(yscrollcommand=scrollbar.set)
        scrollbar.pack(side="right",fill="y")
        self.tree.pack(fill="both",expand=True)
        self.tree.bind("<<TreeviewSelect>>",self.select_row)
        editor=ttk.Frame(mapping)
        editor.pack(fill="x",pady=4)
        self.machine=tk.StringVar()
        self.tag=tk.StringVar(value=TAGS[0])
        self.node=tk.StringVar()
        for widget in (ttk.Entry(editor,textvariable=self.machine,width=23),
                       ttk.Combobox(editor,textvariable=self.tag,values=TAGS,width=24,state="readonly"),
                       ttk.Entry(editor,textvariable=self.node,width=35)):
            widget.pack(side="left",padx=2,fill="x",expand=True)
            self.controls.append(widget)
        for title,fn in (("Ekle",self.add_row),("Güncelle",self.update_row),("Sil",self.remove_row)):
            b=ttk.Button(editor,text=title,command=fn,width=8)
            b.pack(side="left",padx=2)
            self.controls.append(b)
        actions=ttk.LabelFrame(frame,text="3. Bağlantı doğrulama ve servis yönetimi",padding=8)
        actions.pack(fill="x")
        token_row=ttk.Frame(actions)
        token_row.pack(fill="x")
        ttk.Label(token_row,text="Gateway token (Supabase anahtarı değil)").pack(side="left")
        self.token=tk.StringVar()
        entry=ttk.Entry(token_row,textvariable=self.token,show="*",width=28)
        entry.pack(side="left",padx=6,fill="x",expand=True)
        self.controls.append(entry)
        buttons=ttk.Frame(actions)
        buttons.pack(fill="x",pady=(6,0))
        import_btn=ttk.Button(buttons,text="ERP profili al",command=self.import_draft)
        import_btn.pack(side="left",padx=3)
        self.controls.append(import_btn)
        self.save_btn=ttk.Button(buttons,text="Profili kaydet",command=self.save)
        self.test_btn=ttk.Button(buttons,text="Bağlantıyı test et ve token'ı kaydet",command=self.test)
        self.start_btn=ttk.Button(buttons,text="Otomatik servisi başlat",command=self.start)
        self.stop_btn=ttk.Button(buttons,text="Servisi durdur",command=self.stop)
        for button in (self.save_btn,self.test_btn,self.start_btn,self.stop_btn):
            button.pack(side="left",padx=3)
        ttk.Label(frame,textvariable=self.status,wraplength=960).pack(anchor="w",pady=(7,0))
        ttk.Label(frame,text="Servis çalışıyor durumu tek başına canlı veri aktarımını kanıtlamaz. ERP web panelini kontrol edin.").pack(anchor="w")
        self.load(self.saved)
        root.protocol("WM_DELETE_WINDOW",self.close)
        root.after(150,self.tick)

    def load(self,profile):
        profile=profile or {"application_uri":"urn:forgeos:gateway","poll_interval_seconds":2}
        for key,var in self.vars.items():
            var.set("" if profile.get(key) is None else str(profile[key]))
        self.tree.delete(*self.tree.get_children())
        for machine in profile.get("machines",[]):
            for tag in machine["tags"]:
                self.tree.insert("","end",values=(machine["machine_id"],tag["name"],tag["node_id"]))

    def import_draft(self):
        if self.busy or self.state!=1: return
        path=filedialog.askopenfilename(parent=self.root,filetypes=[("JSON","*.json")])
        if not path: return
        self.load_draft(path)

    def load_draft(self,path):
        if self.busy or self.state!=1: return False
        try:
            profile=read_draft(path)
        except Exception:
            self.status.set("Geçersiz ERP profil taslağı. Yalnız kayıt aracından çıkan JSON dosyasını seçin.")
            return False
        # Do not save or start anything. Existing profile/queue stays intact until
        # the operator selects local trust files and passes the usual save guard.
        self.token.set("")
        self.load(profile)
        self.status.set("ERP profili alındı. Yerel sertifika ve anahtarları seçin; ardından profili kaydedin.")
        return True

    def changed(self,*_):
        if hasattr(self,"status") and not self.busy:
            self.status.set("Değişiklikleri kaydedin. Bağlantı ve kimlik kontrolleri yeniden uygulanır.")

    def pick(self,key):
        path=filedialog.askopenfilename(parent=self.root)
        if path: self.vars[key].set(path)

    def select_row(self,_):
        selection=self.tree.selection()
        if selection:
            machine,tag,node=self.tree.item(selection[0],"values")
            self.machine.set(machine);self.tag.set(tag);self.node.set(node)

    def values(self):
        values=(self.machine.get().strip(),self.tag.get(),self.node.get().strip())
        if not values[0] or not values[2] or values[1] not in TAGS:
            self.status.set("Makine kimliği, tag ve NodeId zorunludur.")
            return None
        return values

    def add_row(self):
        if self.busy or self.state!=1: return
        values=self.values()
        if values: self.tree.insert("","end",values=values);self.changed()

    def update_row(self):
        if self.busy or self.state!=1: return
        values=self.values()
        if values and self.tree.selection():
            self.tree.item(self.tree.selection()[0],values=values);self.changed()

    def remove_row(self):
        if self.busy or self.state!=1: return
        self.tree.delete(*self.tree.selection());self.changed()

    def payload(self):
        raw={key:var.get().strip() for key,var in self.vars.items()}
        raw["poll_interval_seconds"]=int(raw["poll_interval_seconds"])
        raw["https_ca_file"]=raw["https_ca_file"] or None
        groups={}
        for item in self.tree.get_children():
            machine,tag,node=self.tree.item(item,"values")
            groups.setdefault(machine,[]).append({"name":tag,"node_id":node})
        raw["machines"]=[{"machine_id":machine,"tags":tags} for machine,tags in groups.items()]
        return raw

    def prepared(self):
        try: return self.saved is not None and self.payload()==self.saved
        except ValueError: return False

    def run_task(self,label,fn):
        if self.busy: return
        self.busy=True
        self.status.set(label+"…")
        self.toggle()
        def task():
            try: self.events.put((True,fn(),label))
            except Exception as exc:
                # Never display subprocess output or secret values.
                self.events.put((False,type(exc).__name__,label))
        threading.Thread(target=task,daemon=True).start()

    def save(self):
        try: proposed=self.payload()
        except ValueError:
            self.status.set("Okuma aralığı tam sayı olmalıdır.");return
        self.run_task("Profil kaydetme",lambda:self.admin.save(proposed))

    def test(self):
        if not self.prepared():
            self.status.set("Önce güncel profili kaydedin.");return
        token=self.token.get()
        if not 1<=len(token)<=1024 or not token.isascii() or any(not 33<=ord(c)<=126 for c in token):
            self.status.set("Geçerli Gateway token girin.");return
        self.token.set("")
        self.run_task("Şifreli bağlantı testi ve servis token kaydı",lambda:self.admin.test_and_provision(token))

    def start(self):
        if not self.prepared():
            self.status.set("Önce güncel profili kaydedin.");return
        self.run_task("Servis başlatma",self.admin.start)

    def stop(self):
        self.run_task("Güvenli servis durdurma",self.admin.stop)

    def toggle(self):
        edit=not self.busy and self.state==1
        for widget in self.controls:
            widget.configure(state=("readonly" if isinstance(widget,ttk.Combobox) else "normal") if edit else "disabled")
        for button in (self.save_btn,self.test_btn,self.start_btn):
            button.configure(state="normal" if edit else "disabled")
        self.stop_btn.configure(state="normal" if not self.busy and self.state==4 else "disabled")

    def tick(self):
        while not self.events.empty():
            ok,result,label=self.events.get_nowait()
            if ok and isinstance(result,dict):
                self.saved=result
                self.load(result)
            self.busy=False
            self.status.set(label+" başarılı." if ok else label+" başarısız. Profil, bağlantı, yetki ve servis durumunu kontrol edin ("+result+").")
        if not self.busy:
            try:
                snapshot=self.admin.snapshot()
                self.state=snapshot["state"]
                state={1:"Durduruldu",2:"Başlatılıyor",3:"Durduruluyor",4:"Çalışıyor"}.get(self.state,"Geçiş")
                worker={None:"—","starting_worker":"Başlatılıyor","worker_process_running":"Süreç açık",
                        "retry_wait":"Yeniden deneme bekliyor","stopped":"Durduruldu"}.get(snapshot["worker_state"],"—")
                token="Kayıt mevcut (çalışma sırasında doğrulanır)" if snapshot["credential_present"] else "Kayıt yok"
                self.service_status.set(f"Servis: {state} | Gateway: {worker} | Token: {token}")
            except Exception:
                self.state=None
                self.service_status.set("Servis durumu alınamadı")
            self.toggle()
        self.root.after(750,self.tick)

    def close(self):
        if not self.busy:
            self.token.set("")
            self.root.destroy()


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--smoke-report",type=Path)
    p.add_argument("--smoke-draft",type=Path)
    args=p.parse_args()
    root=tk.Tk()
    root.withdraw()
    try:
        admin=InstalledService()
        admin.verify_installation()
        app=ServiceApp(root,admin)
        root.deiconify()
        if args.smoke_report:
            def smoke():
                evidence={"passed":app.state==1 and app.saved is not None
                    and app.prepared() and len(app.tree.get_children())>=1
                    and str(app.save_btn["state"])=="normal"}
                if args.smoke_draft:
                    before=admin.read_profile()
                    imported=app.load_draft(args.smoke_draft)
                    after=admin.read_profile()
                    evidence["draft_imported_without_save"]=bool(imported and
                        app.payload()==read_draft(args.smoke_draft) and
                        not app.prepared() and before==after and not app.token.get())
                    evidence["passed"]=evidence["passed"] and evidence["draft_imported_without_save"]
                args.smoke_report.write_text(json.dumps(evidence),encoding="utf-8")
                app.close()
            root.after(1800,smoke)
        root.mainloop()
        return 0
    except Exception as exc:
        if args.smoke_report:
            args.smoke_report.write_text(json.dumps({"passed":False,"error":type(exc).__name__}),encoding="utf-8")
        else:
            from tkinter import messagebox
            messagebox.showerror("ForgeOS Gateway","Kurulum doğrulanamadı. Yönetici olarak açın ve servis kurulumunu kontrol edin.",parent=root)
        root.destroy()
        return 1


if __name__=="__main__":
    raise SystemExit(main())
