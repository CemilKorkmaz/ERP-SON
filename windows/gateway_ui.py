"""Local simulation UI. The existing packaged CLI owns collection and delivery."""
from __future__ import annotations

import argparse
import collections
import contextlib
import http.client
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
import tkinter as tk
from tkinter import ttk, messagebox, filedialog
from urllib.parse import urlsplit
import uuid

TITLE = "ForgeOS Gateway | Yerel simülasyon"
MACHINES = {"furnace-melt-01": "Ergitme", "furnace-hold-01": "Bekletme",
            "furnace-homo-01": "Homojen"}
FLAGS = getattr(subprocess, "CREATE_NO_WINDOW", 0)


@contextlib.contextmanager
def ui_lock(folder):
    import msvcrt
    with (folder / "ui.lock").open("a+b") as handle:
        if handle.seek(0, os.SEEK_END) == 0:
            handle.write(b"0")
            handle.flush()
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        try:
            yield
        finally:
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)


def command(worker, *args):
    result = subprocess.run([str(worker), *map(str, args)], capture_output=True,
                            timeout=30, creationflags=FLAGS)
    if result.returncode:
        raise RuntimeError("Gateway yapılandırması doğrulanamadı.")
    return result


def api_port(config):
    address = urlsplit(json.loads(config.read_text(encoding="utf-8"))["backend_url"])
    if (address.scheme != "http" or address.hostname != "127.0.0.1"
            or not address.port or address.username is not None
            or address.password is not None or address.path or address.query or address.fragment):
        raise ValueError("Yalnızca yerel simülasyon desteklenir.")
    return address.port


def snapshots(port):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        connection.request("GET", "/api/machines",
                           headers={"Authorization": "Bearer demo-viewer-token"})
        response = connection.getresponse()
        if response.status != 200:
            raise ValueError("API yanıtı başarısız")
        payload = response.read(1_000_001)
        if len(payload) > 1_000_000:
            raise ValueError("API yanıtı fazla büyük")
        rows = json.loads(payload)
        if not isinstance(rows, list):
            raise ValueError("Beklenmeyen API yanıtı")
        return {row["machine_id"]: row for row in rows
                if isinstance(row, dict) and row.get("machine_id") in MACHINES
                and row.get("source") == "simulation"}
    finally:
        connection.close()


def acknowledged_total(metrics):
    totals = metrics.get("http_delivery_totals") if metrics else None
    value = totals.get("ack") if isinstance(totals, dict) else None
    return value if type(value) is int and value >= 0 else None


def parse_metrics(line):
    marker = " gateway_metrics "
    if marker not in line:
        return None
    try:
        value = json.loads(line.split(marker, 1)[1])
        return value if isinstance(value, dict) and type(value.get("opcua_connected")) is bool else None
    except ValueError:
        return None


class App:
    def __init__(self, root, worker, config):
        self.root, self.worker, self.config = root, worker, config
        self.port = api_port(config)
        self.profile_generation = 0
        self.process = None
        self.stop_file = None
        self.started_at = 0
        self.stop_requested = False
        self.closing = False
        self.guard = threading.Lock()
        self.metrics = None
        self.metrics_at = 0
        self.api = None
        self.api_at = 0
        self.lines = collections.deque(maxlen=200)
        self.reader = None
        self.finished = False
        self.last_exit = None
        self.stop_verified = False
        self.exit_event = threading.Event()

        root.title(TITLE)
        root.geometry("850x620")
        root.minsize(650, 480)
        body = ttk.Frame(root, padding=18)
        body.pack(fill="both", expand=True)
        ttk.Label(body, text="ForgeOS Gateway", font=("Segoe UI", 21, "bold")).pack(anchor="w")
        ttk.Label(body, text="YEREL SİMÜLASYON · Gerçek PLC veya bulut bağlantısı yok").pack(anchor="w", pady=(0, 12))
        controls = ttk.Frame(body)
        controls.pack(fill="x")
        self.start_btn = ttk.Button(controls, text="Başlat", command=self.start)
        self.start_btn.pack(side="left")
        self.stop_btn = ttk.Button(controls, text="Durdur", command=self.stop, state="disabled")
        self.stop_btn.pack(side="left", padx=8)
        self.settings_btn = ttk.Button(controls, text="Ayarlar", command=self.open_settings)
        self.settings_btn.pack(side="left")
        self.production_btn = ttk.Button(controls, text="Üretim modu…", command=self.open_production)
        self.production_btn.pack(side="left", padx=5)
        self.state = tk.StringVar(value="Durduruldu")
        ttk.Label(controls, textvariable=self.state).pack(side="left", padx=8)
        self.indicators = {}
        panel = ttk.LabelFrame(body, text="Gateway ölçümleri (yaklaşık 10 sn)", padding=10)
        panel.pack(fill="x", pady=12)
        for i, (key, title) in enumerate([
            ("opc", "OPC UA"), ("api", "Yerel API erişimi"), ("ack", "Onaylanan / oturum"),
            ("pending", "Bekleyen"), ("errors", "Hata kuyruğu"), ("read", "Son kaynak okuması (UTC)")
        ]):
            variable = tk.StringVar(value="—")
            self.indicators[key] = variable
            ttk.Label(panel, text=title).grid(row=i//2, column=(i%2)*2, sticky="w", padx=(0, 8), pady=4)
            ttk.Label(panel, textvariable=variable).grid(row=i//2, column=(i%2)*2+1, sticky="w", padx=(0, 18))
        ttk.Label(body, text="Fırınlar — API'deki son kayıtlar (canlı kaynak bağlantısı değildir)").pack(anchor="w")
        self.table = ttk.Treeview(body, columns=("temp", "target", "state"), show="tree headings", height=3)
        for key, title in [("#0", "Fırın"), ("temp", "Sıcaklık °C"), ("target", "Hedef °C"), ("state", "Durum")]:
            self.table.heading(key, text=title)
            self.table.column(key, width=145, anchor="w")
        for key, name in MACHINES.items():
            self.table.insert("", "end", iid=key, text=name, values=("—", "—", "—"))
        self.table.pack(fill="x", pady=(5, 10))
        ttk.Label(body, text="İşlem kayıtları (son 200 satır)").pack(anchor="w")
        logframe = ttk.Frame(body)
        logframe.pack(fill="both", expand=True)
        scroll = ttk.Scrollbar(logframe)
        scroll.pack(side="right", fill="y")
        self.log = tk.Text(logframe, height=10, wrap="word", state="disabled", yscrollcommand=scroll.set)
        self.log.pack(fill="both", expand=True)
        scroll.config(command=self.log.yview)
        root.protocol("WM_DELETE_WINDOW", self.close)
        threading.Thread(target=self.poll_api, daemon=True).start()
        root.after(250, self.tick)

    def append(self, line):
        with self.guard:
            self.lines.append(line[:3000])

    def poll_api(self):
        while not self.exit_event.is_set():
            with self.guard:
                port, generation = self.port, self.profile_generation
            try:
                rows = snapshots(port)
            except (OSError, ValueError, http.client.HTTPException, TypeError, KeyError):
                rows = None
            with self.guard:
                if generation == self.profile_generation:
                    self.api, self.api_at = rows, time.monotonic()
            self.exit_event.wait(2)

    def read_worker(self, process):
        with process.stdout:
            for line in process.stdout:
                line = line.rstrip()
                metrics = parse_metrics(line)
                with self.guard:
                    if metrics is not None:
                        self.metrics, self.metrics_at = metrics, time.monotonic()
                    self.lines.append(line[:3000])

    def open_production(self):
        if self.process is not None or self.closing:
            return
        folder = filedialog.askdirectory(parent=self.root, title="Üretim profili için ayrı klasör seçin")
        if folder:
            try:
                subprocess.Popen([sys.executable, "--production-folder", folder], creationflags=FLAGS)
            except OSError:
                messagebox.showerror(TITLE, "Üretim arayüzü açılamadı", parent=self.root)

    def save_settings(self, opcua, api, interval):
        if self.process is not None or self.closing:
            raise RuntimeError("Gateway çalışırken ayarlar değiştirilemez.")
        # CLI validates all fields and holds the same lock used by the worker.
        command(self.worker, "update-demo", "--config", self.config,
                "--opcua-port", opcua, "--api-port", api, "--poll-interval", interval)
        new_port = api_port(self.config)
        with self.guard:
            self.port = new_port
            self.profile_generation += 1
            self.api, self.api_at = None, 0
            self.metrics, self.metrics_at = None, 0
        self.append("Simülasyon ayarları kaydedildi.")
 
    def open_settings(self):
        if self.process is not None or self.closing:
            return
        config = json.loads(self.config.read_text(encoding="utf-8"))
        # Original pilot profiles get the same in-memory mapping as the worker.
        checked = command(self.worker, "check-config", "--config", self.config, "--show-machines")
        config["machines"] = json.loads(checked.stdout)["machines"]
        dialog = tk.Toplevel(self.root)
        dialog.title("Gateway yapılandırması — yerel simülasyon")
        dialog.transient(self.root)
        dialog.grab_set()
        frame = ttk.Frame(dialog, padding=16)
        frame.pack(fill="both", expand=True)
        ttk.Label(frame, text="Yalnızca 127.0.0.1 · Gerçek PLC ve bulut kapalı").grid(
            row=0, column=0, columnspan=2, sticky="w", pady=(0, 10))
        values = [
            ("OPC UA portu", urlsplit(config["endpoint"]).port),
            ("Yerel API portu", urlsplit(config["backend_url"]).port),
            ("Veri okuma aralığı (1–60 sn)", config["poll_interval_seconds"]),
        ]
        self.settings_vars = []
        for i, (label, value) in enumerate(values, 1):
            var = tk.StringVar(value=str(value))
            self.settings_vars.append(var)
            ttk.Label(frame, text=label).grid(row=i, column=0, sticky="w", pady=4)
            ttk.Entry(frame, textvariable=var, width=20).grid(row=i, column=1, sticky="ew")
        ttk.Label(frame, text="Simülasyon makine ve tag eşleştirmeleri (salt okunur)").grid(
            row=4, column=0, columnspan=2, sticky="w", pady=(12, 4))
        tags = ttk.Treeview(frame, columns=("node",), show="tree headings", height=9)
        tags.heading("#0", text="Makine / Tag")
        tags.heading("node", text="OPC UA NodeId")
        tags.column("#0", width=180)
        tags.column("node", width=340)
        for machine in config["machines"]:
            parent = tags.insert("", "end", text=MACHINES.get(machine["machine_id"], machine["machine_id"]))
            for tag in machine["tags"]:
                tags.insert(parent, "end", text=tag["name"], values=(tag["node_id"],))
        tags.grid(row=5, column=0, columnspan=2, sticky="nsew")
        status = tk.StringVar(value="")
        self.settings_status = status
        ttk.Label(frame, textvariable=status, wraplength=480).grid(row=6, column=0, columnspan=2, sticky="w")
        def save():
            try:
                self.save_settings(*(int(v.get()) for v in self.settings_vars))
            except (ValueError, OSError, RuntimeError, subprocess.TimeoutExpired):
                status.set("Kaydedilemedi: port 1–65535, aralık 1–60 sn olmalı. Gateway durmalı; adres değişiminde kuyruk boş olmalı.")
                return
            dialog.destroy()
        self.settings_save_btn = ttk.Button(frame, text="Kaydet", command=save)
        self.settings_save_btn.grid(row=7, column=0, sticky="w", pady=(10, 0))
        ttk.Button(frame, text="Vazgeç", command=dialog.destroy).grid(row=7, column=1, sticky="e")
        self.settings_dialog = dialog

    def start(self):
        if self.process is not None or self.closing:
            return
        self.stop_file = self.config.parent / ("stop-" + uuid.uuid4().hex + ".request")
        self.stop_requested = False
        self.stop_verified = False
        self.last_exit = None
        with self.guard:
            self.metrics, self.metrics_at = None, 0
        try:
            self.process = subprocess.Popen(
                [str(self.worker), "run", "--config", str(self.config), "--stop-file", str(self.stop_file)],
                cwd=self.config.parent, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, encoding="utf-8", errors="replace", creationflags=FLAGS)
        except OSError as exc:
            self.append("Başlatılamadı: " + type(exc).__name__)
            self.state.set("Başlatılamadı")
            return
        self.started_at = time.time()
        self.reader = threading.Thread(target=self.read_worker, args=(self.process,), daemon=True)
        self.reader.start()
        self.start_btn.config(state="disabled")
        self.settings_btn.config(state="disabled")
        self.production_btn.config(state="disabled")
        self.stop_btn.config(state="normal")
        self.state.set("Gateway çalışıyor — ölçüm bekleniyor")
        self.append("Gateway işlemi başlatıldı.")

    def stop(self):
        if self.process is None or self.process.poll() is not None or self.stop_requested:
            return
        try:
            self.stop_file.touch(exist_ok=False)
        except OSError as exc:
            self.append("Durdurma isteği yazılamadı: " + type(exc).__name__)
            return
        self.stop_requested = True
        self.stop_btn.config(state="disabled")
        self.state.set("Güvenli kapatma / kuyruk boşaltma bekleniyor")
        self.append("Güvenli kapatma istendi; işlem zorla sonlandırılmayacak.")

    def check_exit(self):
        if self.process is None or self.process.poll() is None:
            return
        if self.reader and self.reader.is_alive():
            return
        code = self.process.returncode
        self.last_exit = code
        status_file = self.config.parent / "shutdown.json"
        self.stop_verified = False
        if code == 0 and self.stop_requested:
            try:
                status = json.loads(status_file.read_text(encoding="utf-8"))
                self.stop_verified = (status_file.stat().st_mtime >= self.started_at - 1
                    and status["shutdown_reason"] == "external_stop"
                    and status["shutdown_stages"]["sqlite_closed"]["completed"] is True
                    and status["shutdown_stages"]["default_executor_shutdown"]["completed"] is True)
            except (OSError, ValueError, KeyError, TypeError):
                pass
        if self.stop_verified:
            self.state.set("Güvenli kapatıldı — yerel kuyruk korundu")
        else:
            self.state.set(f"İşlem sona erdi ({code}); güvenli kapanış doğrulanmadı")
        self.append(self.state.get())
        if self.stop_requested:
            try:
                self.stop_file.unlink(missing_ok=True)
            except OSError:
                pass
        self.process = None
        self.stop_btn.config(state="disabled")
        if not self.closing:
            self.start_btn.config(state="normal")
            self.settings_btn.config(state="normal")
            self.production_btn.config(state="normal")

    def tick(self):
        self.check_exit()
        if self.closing and self.process is None:
            self.exit_event.set()
            self.finished = True
            self.root.destroy()
            return
        now = time.monotonic()
        with self.guard:
            metrics = self.metrics if self.process is not None and now-self.metrics_at < 25 else None
            rows = self.api if now-self.api_at < 8 else None
            lines = tuple(self.lines)
        if self.process is not None and not self.stop_requested and not self.closing:
            status = "Gateway çalışıyor — ölçüm bekleniyor"
            if metrics and not metrics["opcua_connected"]:
                status = "Gateway çalışıyor — OPC UA bağlantısı yok"
            elif metrics and metrics.get("last_successful_read_at"):
                status = "Gateway çalışıyor — ölçüm alındı"
            if self.state.get() != status:
                self.state.set(status)
        self.indicators["api"].set("Erişilebilir" if rows is not None else "Erişilemiyor / bekleniyor")
        self.indicators["opc"].set(("Bağlı" if metrics["opcua_connected"] else "Bağlı değil") if metrics else "—")
        ack = acknowledged_total(metrics)
        self.indicators["ack"].set(str(ack) if ack is not None else "—")
        for label, key in [("pending", "pending"),
                           ("errors", "error_queue"), ("read", "last_successful_read_at")]:
            val = metrics.get(key) if metrics else None
            self.indicators[label].set(str(val) if val is not None else "—")
        for key in MACHINES:
            row = (rows or {}).get(key, {})
            values = row.get("values") or {}
            if not isinstance(values, dict):
                values = {}
            def display(tag):
                value = values.get(tag)
                return str(value) if isinstance(value, (str, float, int)) else "—"
            self.table.item(key, values=tuple(display(t) for t in
                            ("temperature_actual", "temperature_target", "machine_state")))
        if lines != getattr(self, "displayed_lines", None):
            self.displayed_lines = lines
            self.log.config(state="normal")
            self.log.delete("1.0", "end")
            self.log.insert("end", "\n".join(lines))
            self.log.see("end")
            self.log.config(state="disabled")
        self.root.after(250, self.tick)

    def close(self):
        self.closing = True
        self.start_btn.config(state="disabled")
        self.settings_btn.config(state="disabled")
        self.production_btn.config(state="disabled")
        self.stop()


def smoke(app, report):
    """Drive the real Tk buttons and inspect live labels; never fake data."""
    deadline = time.monotonic() + 100
    evidence = {"passed": False, "frozen": bool(getattr(sys, "frozen", False))}
    phase = "run"
    # Drive actual settings widgets, prove invalid input is non-destructive.
    before = app.config.read_bytes()
    app.settings_btn.invoke()
    app.settings_vars[2].set("0")
    app.settings_save_btn.invoke()
    if app.config.read_bytes() != before or not app.settings_status.get():
        report.write_text(json.dumps({"passed":False,"error":"invalid_settings_not_rejected"}), encoding="utf-8")
        app.close()
        return
    app.settings_vars[2].set("1")
    app.settings_save_btn.invoke()
    if (app.settings_dialog.winfo_exists() or
            json.loads(app.config.read_text(encoding="utf-8"))["poll_interval_seconds"] != 1):
        report.write_text(json.dumps({"passed":False,"error":"settings_not_saved"}), encoding="utf-8")
        app.close()
        return
    evidence.update(settings_invalid_rejected=True, settings_persisted=True, poll_interval_seconds=1)
    app.start_btn.invoke()

    def advance():
        nonlocal phase
        if phase == "run":
            with app.guard:
                metrics = dict(app.metrics or {})
            rows = [app.table.item(key, "values") for key in MACHINES]
            if (app.indicators["opc"].get() == "Bağlı"
                    and app.indicators["api"].get() == "Erişilebilir"
                    and app.state.get() == "Gateway çalışıyor — ölçüm alındı"
                    and (acknowledged_total(metrics) or 0) > 0
                    and app.indicators["ack"].get().isdigit()
                    and int(app.indicators["ack"].get()) > 0
                    and all(row[0] != "—" for row in rows)
                    and str(app.start_btn["state"]) == "disabled"
                    and str(app.settings_btn["state"]) == "disabled"
                    and metrics.get("poll_interval_seconds") == 1):
                evidence.update(measurement_status_verified=True, acknowledged=int(app.indicators["ack"].get()), machine_rows=len(rows),
                                opcua_connected=True, api_reachable=True, duplicate_start_disabled=True,
                                settings_disabled_while_running=True, worker_poll_interval_verified=True)
                app.stop_btn.invoke()
                phase = "stop"
            elif time.monotonic() > deadline or app.process is None:
                evidence["timeout_diagnostics"] = {
                    "opcua_label": app.indicators["opc"].get(),
                    "api_label": app.indicators["api"].get(),
                    "ack_label": app.indicators["ack"].get(),
                    "http_delivery_totals": metrics.get("http_delivery_totals"),
                    "collector_ack": metrics.get("total_acknowledged"),
                    "machine_rows_populated": sum(row[0] != "—" for row in rows),
                    "start_disabled": str(app.start_btn["state"]) == "disabled",
                    "worker_exit": app.last_exit,
                }
                app.stop()
                phase = "failed"
        if phase in {"stop", "failed"} and app.process is None:
            evidence["graceful_stop"] = app.stop_verified
            evidence["passed"] = phase == "stop" and app.stop_verified and evidence["frozen"]
            report.write_text(json.dumps(evidence), encoding="utf-8")
            app.close()
            return
        app.root.after(250, advance)
    app.root.after(500, advance)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", type=Path)
    parser.add_argument("--production-folder", type=Path)
    parser.add_argument("--production-smoke-report", type=Path)
    parser.add_argument("--opcua-port", type=int, default=4840)
    parser.add_argument("--api-port", type=int, default=8000)
    parser.add_argument("--smoke-report", type=Path)
    args = parser.parse_args()
    if not getattr(sys, "frozen", False):
        raise RuntimeError("Use the packaged Windows UI")
    worker = Path(sys.executable).resolve().parent.parent / "ForgeOS-Gateway.exe"
    smoke_token = os.environ.pop("FORGEOS_GUI_SMOKE_TOKEN", None)
    if args.production_folder:
        from windows.production_ui import ProductionApp, smoke as production_smoke
        folder = args.production_folder.resolve()
        root = tk.Tk()
        root.withdraw()
        try:
            folder.mkdir(parents=True, exist_ok=True)
            with ui_lock(folder):
                app = ProductionApp(root, worker, folder)
                root.deiconify()
                if args.production_smoke_report:
                    if not smoke_token:
                        raise ValueError("Missing synthetic smoke token")
                    production_smoke(app, args.production_smoke_report.resolve(), smoke_token)
                root.mainloop()
            if args.production_smoke_report:
                return 0 if json.loads(args.production_smoke_report.read_text(encoding="utf-8"))["passed"] else 1
            return 0
        except Exception as exc:
            if args.production_smoke_report:
                args.production_smoke_report.write_text(json.dumps({"passed":False,"error":type(exc).__name__}),encoding="utf-8")
            else:
                messagebox.showerror("ForgeOS Gateway", "Üretim arayüzü açılamadı: "+type(exc).__name__, parent=root)
            return 1
    if args.production_smoke_report:
        parser.error("production smoke requires production folder")
    folder = (args.profile or Path(os.environ["LOCALAPPDATA"]) / "ForgeOS" / "demo-ui").resolve()
    root = tk.Tk()
    root.withdraw()
    try:
        folder.mkdir(parents=True, exist_ok=True)
        with ui_lock(folder):
            config = folder / "config.json"
            if not config.exists():
                command(worker, "init-demo", "--config", config, "--opcua-port", args.opcua_port,
                        "--api-port", args.api_port)
            command(worker, "check-config", "--config", config)
            app = App(root, worker, config)
            root.deiconify()
            if args.smoke_report:
                smoke(app, args.smoke_report.resolve())
            root.mainloop()
        if args.smoke_report:
            return 0 if json.loads(args.smoke_report.read_text(encoding="utf-8"))["passed"] else 1
        return 0
    except Exception as exc:
        if args.smoke_report:
            args.smoke_report.write_text(json.dumps({"passed": False, "error": type(exc).__name__}), encoding="utf-8")
        else:
            messagebox.showerror(TITLE, "Arayüz açılamadı: " + type(exc).__name__, parent=root)
        return 1


if __name__ == "__main__":
    sys.exit(main())
