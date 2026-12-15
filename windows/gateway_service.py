"""Native Windows SCM host for the production Gateway; never handles plaintext tokens."""
from __future__ import annotations

import argparse
import ctypes
from ctypes import wintypes
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import threading
import time
import uuid

SERVICE_STOPPED, SERVICE_START_PENDING, SERVICE_STOP_PENDING, SERVICE_RUNNING = 1, 2, 3, 4
SERVICE_WIN32_OWN_PROCESS = 0x10
SERVICE_ACCEPT_STOP, SERVICE_ACCEPT_SHUTDOWN = 1, 4
SERVICE_CONTROL_STOP, SERVICE_CONTROL_INTERROGATE, SERVICE_CONTROL_SHUTDOWN = 1, 4, 5


class ServiceStatus(ctypes.Structure):
    _fields_ = [(name, wintypes.DWORD) for name in (
        "dwServiceType","dwCurrentState","dwControlsAccepted","dwWin32ExitCode",
        "dwServiceSpecificExitCode","dwCheckPoint","dwWaitHint")]


def worker_path():
    if not getattr(sys,"frozen",False):
        raise RuntimeError("Use the packaged service host")
    return Path(sys.executable).resolve().parent.parent/"ForgeOS-Gateway.exe"


def write_status(folder, **fields):
    target=folder/"service-status.json"
    temp=folder/(".service-status-"+uuid.uuid4().hex+".tmp")
    try:
        with temp.open("x",encoding="utf-8") as stream:
            json.dump({"version":1,"updated_unix":time.time(),**fields},stream)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp,target)
    finally:
        temp.unlink(missing_ok=True)


def supervise(worker, config, stopping, pulse=lambda:None):
    """Restart failed workers with bounded backoff; request cooperative stop only."""
    folder=config.parent/"production-data"
    if folder.is_symlink() or not folder.is_dir() or folder.resolve().parent!=config.parent.resolve():
        raise ValueError("Production data folder must be provisioned")
    from windows.gateway_launcher import queue_lock
    # Distinct host lock; the child owns the normal queue lock.
    host_lock=folder/"service-host"
    host_lock.mkdir(exist_ok=True)
    if host_lock.is_symlink() or host_lock.resolve().parent!=folder.resolve():
        raise ValueError("Invalid host lock directory")
    with queue_lock(host_lock):
        attempt=0
        process=None
        marker=None
        try:
            while not stopping():
                marker=folder/("stop-"+uuid.uuid4().hex+".request")
                attempt+=1
                started=time.monotonic()
                write_status(folder,state="starting_worker",attempt=attempt)
                try:
                    process=subprocess.Popen([str(worker),"run-production","--config",str(config),
                        "--stop-file",str(marker),"--stored-token"],
                        cwd=config.parent,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
                    write_status(folder,state="worker_process_running",attempt=attempt,worker_pid=process.pid)
                    while process.poll() is None:
                        if stopping():
                            marker.touch(exist_ok=True)
                            pulse()
                        time.sleep(.25)
                    code=process.returncode
                except OSError:
                    if process is not None and process.poll() is None:
                        raise
                    code=1
                finally:
                    if process is not None and process.poll() is not None:
                        marker.unlink(missing_ok=True)
                        process=None
                if stopping():
                    write_status(folder,state="stopped",attempt=attempt,worker_exit_code=code)
                    return 0 if code==0 else 1
                duration=time.monotonic()-started
                if duration>=300:
                    attempt=1
                delay=min(60,5*2**min(attempt-1,4))
                write_status(folder,state="retry_wait",attempt=attempt,worker_exit_code=code,retry_seconds=delay)
                until=time.monotonic()+delay
                while not stopping() and time.monotonic()<until:
                    time.sleep(.25)
            write_status(folder,state="stopped",attempt=attempt)
            return 0
        finally:
            # Do not abandon a live worker on a supervisor exception.
            if process is not None and process.poll() is None:
                marker.touch(exist_ok=True)
                while process.poll() is None:
                    pulse()
                    time.sleep(.25)
                marker.unlink(missing_ok=True)


def scm_dispatch(name, worker, config):
    api=ctypes.WinDLL("advapi32",use_last_error=True)
    handler_type=ctypes.WINFUNCTYPE(wintypes.DWORD,wintypes.DWORD,wintypes.DWORD,
                                   ctypes.c_void_p,ctypes.c_void_p)
    main_type=ctypes.WINFUNCTYPE(None,wintypes.DWORD,ctypes.POINTER(wintypes.LPWSTR))
    class Entry(ctypes.Structure):
        _fields_=[("lpServiceName",wintypes.LPWSTR),("lpServiceProc",main_type)]
    api.RegisterServiceCtrlHandlerExW.argtypes=[wintypes.LPCWSTR,handler_type,ctypes.c_void_p]
    api.RegisterServiceCtrlHandlerExW.restype=wintypes.HANDLE
    api.SetServiceStatus.argtypes=[wintypes.HANDLE,ctypes.POINTER(ServiceStatus)]
    api.SetServiceStatus.restype=wintypes.BOOL
    api.StartServiceCtrlDispatcherW.argtypes=[ctypes.POINTER(Entry)]
    api.StartServiceCtrlDispatcherW.restype=wintypes.BOOL
    stop=threading.Event()
    lock=threading.RLock()
    handle=None
    state=SERVICE_START_PENDING
    checkpoint=0

    def status(new_state, error=0):
        nonlocal state, checkpoint
        with lock:
            # A stop can arrive immediately after startup; never report running again.
            if stop.is_set() and new_state==SERVICE_RUNNING:
                new_state=SERVICE_STOP_PENDING
            state=new_state
            pending=state in (SERVICE_START_PENDING,SERVICE_STOP_PENDING)
            checkpoint=checkpoint+1 if pending else 0
            accepted=(SERVICE_ACCEPT_STOP|SERVICE_ACCEPT_SHUTDOWN) if state==SERVICE_RUNNING else 0
            obj=ServiceStatus(SERVICE_WIN32_OWN_PROCESS,state,accepted,error,0,checkpoint,10000 if pending else 0)
            if handle and not api.SetServiceStatus(handle,ctypes.byref(obj)):
                raise OSError("SetServiceStatus failed")

    @handler_type
    def handler(control,event_type,event_data,context):
        try:
            if control in (SERVICE_CONTROL_STOP,SERVICE_CONTROL_SHUTDOWN):
                stop.set()
                status(SERVICE_STOP_PENDING)
            elif control==SERVICE_CONTROL_INTERROGATE:
                status(state)
            else:
                return 120
            return 0
        except Exception:
            return 1

    @main_type
    def service_main(argc,argv):
        nonlocal handle
        handle=api.RegisterServiceCtrlHandlerExW(name,handler,None)
        if not handle:
            return
        code=1
        try:
            status(SERVICE_START_PENDING)
            status(SERVICE_RUNNING)
            code=supervise(worker,config,stop.is_set,lambda:status(SERVICE_STOP_PENDING) if stop.is_set() else None)
        except Exception:
            code=1
        finally:
            try: status(SERVICE_STOPPED,0 if code==0 else 1064)
            except Exception: pass
    table=(Entry*2)(Entry(name,service_main),Entry(None,main_type()))
    if not api.StartServiceCtrlDispatcherW(table):
        raise OSError("SCM dispatcher failed")


def main():
    parser=argparse.ArgumentParser(description="ForgeOS Gateway Windows service supervisor")
    parser.add_argument("--config",required=True,type=Path)
    parser.add_argument("--service-name",default="ForgeOSGateway")
    parser.add_argument("--foreground-stop-file",type=Path)
    args=parser.parse_args()
    if not re.fullmatch(r"ForgeOSGateway[A-Za-z0-9_-]{0,48}",args.service_name):
        raise ValueError("Invalid service name")
    if not args.config.is_absolute() or args.config.is_symlink() or args.config.name!="commissioning.json":
        raise ValueError("Expected absolute production commissioning.json")
    config=args.config.resolve()
    if not config.is_file():
        raise ValueError("Profile does not exist")
    if args.foreground_stop_file:
        # Manual diagnostics under the current account; same worker and stored-token rules.
        marker=args.foreground_stop_file.absolute()
        if marker.parent!=config.parent/"production-data" or not re.fullmatch(r"host-stop-[0-9a-f]{32}\.request",marker.name) or marker.exists():
            raise ValueError("Invalid supervisor stop marker")
        return supervise(worker_path(),config,marker.exists)
    scm_dispatch(args.service_name,worker_path(),config)
    return 0


if __name__=="__main__":
    try:
        sys.exit(main())
    except Exception:
        sys.exit(1)
