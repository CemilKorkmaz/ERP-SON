"""Local deployment operator's candidate Supabase verification screen.

Not shipped in the factory Gateway EXE, not an HTTP route. Optional encrypted local candidate storage.
Run from the trusted ERP deployment workstation/host.
"""
from __future__ import annotations

import json
import queue
import threading
import tkinter as tk
from tkinter import filedialog, ttk, simpledialog

from backend.scripts.supabase_candidate import check
from backend.scripts.supabase_vault import Vault, VaultError

FIELDS = (
    ("project_ref","Supabase proje kimliği",False),
    ("url","Supabase proje URL",False),
    ("publishable","Publishable key (sb_publishable_…)",True),
    ("secret","Sunucu secret key (sb_secret_…)",True),
    ("db_host","Connect ekranındaki veritabanı host",False),
    ("database_url","erp_runtime bağlantı URL (5432)",True),
    ("ca","Supabase SSL CA sertifikası",False),
)
LABELS = {
    "configuration":"Bağlantı bilgileri",
    "supabase_api":"Supabase API ve Auth",
    "database":"PostgreSQL güvenlik kontrolü",
    "schema_preparation_required":"Veritabanı şeması hazırlanmalı veya izinler gözden geçirilmeli",
    "complete":"Salt okunur kontroller başarılı",
}


class App:
    def __init__(self,root):
        self.root=root
        self.events=queue.Queue()
        self.busy=False
        self.vars={}
        self.controls=[]
        self.vault=Vault()
        root.title("ForgeOS ERP | Yeni Supabase bağlantısı")
        root.geometry("900x750")
        root.minsize(780,650)
        frame=ttk.Frame(root,padding=18)
        frame.pack(fill="both",expand=True)
        ttk.Label(frame,text="Yeni Supabase projesini doğrula",font=("TkDefaultFont",17,"bold")).pack(anchor="w")
        ttk.Label(frame,text="Mevcut ERP bağlantısı değişmez. Bu ekran yalnızca salt okunur doğrulama yapar; yeni hesabı etkinleştirmez.",wraplength=750).pack(anchor="w",pady=8)
        form=ttk.LabelFrame(frame,text="Aday proje ayarları",padding=10)
        form.pack(fill="x")
        form.columnconfigure(1,weight=1)
        for i,(key,label,masked) in enumerate(FIELDS):
            var=tk.StringVar()
            self.vars[key]=var
            ttk.Label(form,text=label).grid(row=i,column=0,sticky="w",padx=(0,8),pady=3)
            entry=ttk.Entry(form,textvariable=var,show="*" if masked else "")
            entry.grid(row=i,column=1,sticky="ew",pady=3)
            self.controls.append(entry)
            if key=="ca":
                b=ttk.Button(form,text="Dosya seç",command=self.pick)
                b.grid(row=i,column=2,padx=5);self.controls.append(b)
        vault_frame=ttk.LabelFrame(frame,text="Şifreli bağlantı profilleri (etkinleştirilmez)",padding=8)
        vault_frame.pack(fill="x",pady=8)
        self.profile=tk.StringVar()
        self.selector=ttk.Combobox(vault_frame,textvariable=self.profile,width=26)
        self.selector.pack(side="left",padx=4)
        self.controls.append(self.selector)
        self.save_button=ttk.Button(vault_frame,text="Doğrula ve şifreli kaydet",command=self.save)
        self.load_button=ttk.Button(vault_frame,text="Kayıtlı profili aç",command=self.load)
        self.recheck_button=ttk.Button(vault_frame,text="Kayıtlı profili doğrula",command=self.recheck)
        for button in (self.save_button,self.load_button,self.recheck_button):
            button.pack(side="left",padx=3)
            self.controls.append(button)
        self.button=ttk.Button(frame,text="Kaydetmeden doğrula",command=self.run)
        self.button.pack(anchor="w",pady=4)
        self.status=tk.StringVar(value="Doğrulama henüz yapılmadı.")
        ttk.Label(frame,textvariable=self.status,wraplength=750).pack(anchor="w")
        self.report=tk.Text(frame,height=13,wrap="word",state="disabled")
        self.report.pack(fill="both",expand=True,pady=8)
        ttk.Label(frame,text="Anahtarları GitHub'a, sohbetlere veya fabrika Gateway uygulamasına yapıştırmayın. Parolayı unutursanız kayıtlı profil açılamaz. Kayıtlı profiller aktif bağlantıyı değiştirmez.",wraplength=750).pack(anchor="w")
        root.protocol("WM_DELETE_WINDOW",self.close)
        self.refresh_names()
        root.after(200,self.tick)

    def pick(self):
        path=filedialog.askopenfilename(parent=self.root)
        if path: self.vars["ca"].set(path)

    def refresh_names(self):
        try:
            self.selector.configure(values=self.vault.names())
        except Exception:
            self.status.set("Şifreli profil klasörü açılamadı.")

    def password(self,confirm=False):
        value=simpledialog.askstring("Profil parolası","En az 16 karakterlik güçlü profil parolası:",show="*",parent=self.root)
        if value is None: return None
        if not 16<=len(value)<=256:
            self.status.set("Parola 16–256 karakter olmalıdır.");return None
        if confirm:
            again=simpledialog.askstring("Parolayı doğrula","Aynı parolayı yeniden girin:",show="*",parent=self.root)
            if value!=again:
                self.status.set("Parolalar eşleşmedi.");return None
        return value

    def launch(self,kind,fn):
        if self.busy: return
        self.busy=True
        self.status.set("İşlem devam ediyor…")
        self.button.configure(state="disabled")
        for control in self.controls: control.configure(state="disabled")
        for key in ("publishable","secret","database_url"): self.vars[key].set("")
        def worker():
            try: self.events.put((kind,True,fn()))
            except VaultError as exc: self.events.put((kind,False,str(exc)))
            except Exception: self.events.put((kind,False,"profile_operation_failed"))
        threading.Thread(target=worker,daemon=True).start()

    def run(self):
        raw={key:var.get() for key,var in self.vars.items()}
        self.launch("check",lambda:check(raw))

    def save(self):
        if self.busy: return
        name=self.profile.get().strip()
        password=self.password(confirm=True)
        if password is None: return
        raw={key:var.get() for key,var in self.vars.items()}
        self.launch("save",lambda:self.vault.save(name,password,raw))

    def load(self):
        if self.busy: return
        name=self.profile.get().strip()
        password=self.password()
        if password is None: return
        self.launch("load",lambda:self.vault.load(name,password))

    def recheck(self):
        if self.busy: return
        name=self.profile.get().strip()
        password=self.password()
        if password is None: return
        self.launch("check",lambda:self.vault.recheck(name,password))

    def tick(self):
        if not self.events.empty():
            kind,ok,result=self.events.get_nowait()
            self.busy=False
            self.button.configure(state="normal")
            for control in self.controls: control.configure(state="normal")
            if not ok:
                self.status.set("Profil işlemi başarısız: "+result)
                display={"ok":False,"error":result,"active_configuration_changed":False}
            elif kind=="load":
                # Do not expose decrypted secrets in widgets; recheck uses encrypted CA.
                for key in ("project_ref","url","db_host"):
                    self.vars[key].set(result["settings"][key])
                self.vars["ca"].set("")
                self.status.set("Profil açıldı. Kayıtlı profili doğrula düğmesiyle şifreli ayarları kullanabilirsiniz.")
                display={"profile_unlocked":True,"secrets_displayed":False,"active_configuration_changed":False}
            else:
                display=result
                self.status.set(LABELS.get(result["stage"],"Doğrulama başarısız")+
                    (" — şifreli profil kaydedildi." if kind=="save" and result.get("credentials_saved")
                     else " — etkinleştirme yapılmadı."))
            self.report.configure(state="normal")
            self.report.delete("1.0","end")
            self.report.insert("1.0",json.dumps(display,indent=2,ensure_ascii=False))
            self.report.configure(state="disabled")
            self.refresh_names()
        self.root.after(200,self.tick)

    def close(self):
        if self.busy: return
        for key in ("publishable","secret","database_url"): self.vars[key].set("")
        self.root.destroy()


def main():
    root=tk.Tk()
    App(root)
    root.mainloop()


if __name__=="__main__":
    main()
