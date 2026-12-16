"""Local deployment operator's candidate Supabase verification screen.

Not shipped in the factory Gateway EXE, not an HTTP route, no credential storage.
Run from the trusted ERP deployment workstation/host.
"""
from __future__ import annotations

import json
import queue
import threading
import tkinter as tk
from tkinter import filedialog, ttk

from backend.scripts.supabase_candidate import check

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
        root.title("ForgeOS ERP | Yeni Supabase bağlantısı")
        root.geometry("840x650")
        root.minsize(740,590)
        frame=ttk.Frame(root,padding=18)
        frame.pack(fill="both",expand=True)
        ttk.Label(frame,text="Yeni Supabase projesini doğrula",font=("TkDefaultFont",17,"bold")).pack(anchor="w")
        ttk.Label(frame,text="Mevcut ERP bağlantısı değişmez. Bu ekran yalnızca salt okunur doğrulama yapar; yeni hesabı etkinleştirmez.",wraplength=750).pack(anchor="w",pady=8)
        form=ttk.LabelFrame(frame,text="Aday proje ayarları (sadece bu oturumda)",padding=10)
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
        self.button=ttk.Button(frame,text="Aday bağlantıyı doğrula",command=self.run)
        self.button.pack(anchor="w",pady=8)
        self.status=tk.StringVar(value="Doğrulama henüz yapılmadı.")
        ttk.Label(frame,textvariable=self.status,wraplength=750).pack(anchor="w")
        self.report=tk.Text(frame,height=13,wrap="word",state="disabled")
        self.report.pack(fill="both",expand=True,pady=8)
        ttk.Label(frame,text="Anahtarları GitHub'a, sohbetlere veya fabrika Gateway uygulamasına yapıştırmayın. Bu sürüm bilgileri kaydetmez.",wraplength=750).pack(anchor="w")
        root.protocol("WM_DELETE_WINDOW",self.close)
        root.after(200,self.tick)

    def pick(self):
        path=filedialog.askopenfilename(parent=self.root)
        if path: self.vars["ca"].set(path)

    def run(self):
        if self.busy: return
        raw={key:var.get() for key,var in self.vars.items()}
        self.busy=True
        self.status.set("Aday proje doğrulanıyor…")
        self.button.configure(state="disabled")
        for control in self.controls: control.configure(state="disabled")
        for key in ("publishable","secret","database_url"): self.vars[key].set("")
        def worker():
            self.events.put(check(raw))
        threading.Thread(target=worker,daemon=True).start()

    def tick(self):
        if not self.events.empty():
            result=self.events.get_nowait()
            self.busy=False
            self.button.configure(state="normal")
            for control in self.controls: control.configure(state="normal")
            self.status.set(LABELS.get(result["stage"],"Doğrulama başarısız")+
                (" — kontroller tamamlandı." if result["ok"] else " — etkinleştirme yapılmadı."))
            self.report.configure(state="normal")
            self.report.delete("1.0","end")
            self.report.insert("1.0",json.dumps(result,indent=2,ensure_ascii=False))
            self.report.configure(state="disabled")
        self.root.after(200,self.tick)

    def close(self):
        for key in ("publishable","secret","database_url"): self.vars[key].set("")
        self.root.destroy()


def main():
    root=tk.Tk()
    App(root)
    root.mainloop()


if __name__=="__main__":
    main()
