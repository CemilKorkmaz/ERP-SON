"""Native Windows SCM host; token plaintext only during explicit one-shot provisioning."""
from __future__ import annotations

import argparse
import ctypes
from contextlib import contextmanager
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


class BasicLimits(ctypes.Structure):
    _fields_=[("PerProcessUserTimeLimit",ctypes.c_longlong),("PerJobUserTimeLimit",ctypes.c_longlong),
              ("LimitFlags",wintypes.DWORD),("MinimumWorkingSetSize",ctypes.c_size_t),
              ("MaximumWorkingSetSize",ctypes.c_size_t),("ActiveProcessLimit",wintypes.DWORD),
              ("Affinity",ctypes.c_size_t),("PriorityClass",wintypes.DWORD),("SchedulingClass",wintypes.DWORD)]


class IoCounters(ctypes.Structure):
    _fields_=[(name,ctypes.c_ulonglong) for name in ("ReadOperationCount","WriteOperationCount",
        "OtherOperationCount","ReadTransferCount","WriteTransferCount","OtherTransferCount")]


class ExtendedLimits(ctypes.Structure):
    _fields_=[("BasicLimitInformation",BasicLimits),("IoInfo",IoCounters),
              ("ProcessMemoryLimit",ctypes.c_size_t),("JobMemoryLimit",ctypes.c_size_t),
              ("PeakProcessMemoryUsed",ctypes.c_size_t),("PeakJobMemoryUsed",ctypes.c_size_t)]


@contextmanager
def worker_job():
    """Contain child after launch; an abrupt supervisor death closes the job."""
    kernel=ctypes.WinDLL("kernel32",use_last_error=True)
    kernel.CreateJobObjectW.argtypes=[ctypes.c_void_p,wintypes.LPCWSTR]
    kernel.CreateJobObjectW.restype=wintypes.HANDLE
    kernel.SetInformationJobObject.argtypes=[wintypes.HANDLE,ctypes.c_int,ctypes.c_void_p,wintypes.DWORD]
    kernel.SetInformationJobObject.restype=wintypes.BOOL
    kernel.AssignProcessToJobObject.argtypes=[wintypes.HANDLE,wintypes.HANDLE]
    kernel.AssignProcessToJobObject.restype=wintypes.BOOL
    kernel.OpenProcess.argtypes=[wintypes.DWORD,wintypes.BOOL,wintypes.DWORD]
    kernel.OpenProcess.restype=wintypes.HANDLE
    kernel.CloseHandle.argtypes=[wintypes.HANDLE]
    kernel.CloseHandle.restype=wintypes.BOOL
    job=kernel.CreateJobObjectW(None,None)
    if not job: raise OSError("Cannot create worker job")
    try:
        limits=ExtendedLimits()
        limits.BasicLimitInformation.LimitFlags=0x2000  # KILL_ON_JOB_CLOSE
        if not kernel.SetInformationJobObject(job,9,ctypes.byref(limits),ctypes.sizeof(limits)):
            raise OSError("Cannot configure worker job")
        def attach(process):
            handle=kernel.OpenProcess(0x0101,False,process.pid)
            if not handle: raise OSError("Cannot open worker")
            try:
                if not kernel.AssignProcessToJobObject(job,handle):
                    raise OSError("Cannot attach worker job")
            finally:
                kernel.CloseHandle(handle)
        yield attach
    finally:
        kernel.CloseHandle(job)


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
        for i in range(10):
            try:
                os.replace(temp,target)
                break
            except PermissionError:
                if i==9: raise
                time.sleep(.05)
    finally:
        temp.unlink(missing_ok=True)


@contextmanager
def acquire_host_lock(folder):
    import msvcrt
    file=folder/"gateway.lock"
    if file.is_symlink(): raise ValueError("Invalid host lock")
    with file.open("a+b") as handle:
        if handle.seek(0,os.SEEK_END)==0:
            handle.write(b"0");handle.flush()
        handle.seek(0)
        msvcrt.locking(handle.fileno(),msvcrt.LK_NBLCK,1)
        try:
            yield
        finally:
            handle.seek(0)
            msvcrt.locking(handle.fileno(),msvcrt.LK_UNLCK,1)


def supervise(worker, config, stopping, pulse=lambda:None):
    """Restart failed workers with bounded backoff; request cooperative stop only."""
    folder=config.parent/"production-data"
    if folder.is_symlink() or not folder.is_dir() or folder.resolve().parent!=config.parent.resolve():
        raise ValueError("Production data folder must be provisioned")
    # Distinct host lock; the child owns the normal queue lock.
    host_lock=folder/"service-host"
    host_lock.mkdir(exist_ok=True)
    if host_lock.is_symlink() or host_lock.resolve().parent!=folder.resolve():
        raise ValueError("Invalid host lock directory")
    with acquire_host_lock(host_lock), worker_job() as attach:
        from windows.service_updates import ServiceUpdates
        updater = ServiceUpdates.open(worker,config)
        attempt=0
        process=None
        marker=None
        try:
            while not stopping():
                if updater:
                    worker=updater.current()
                    updater.reset()
                switch=False
                marker=folder/("stop-"+uuid.uuid4().hex+".request")
                attempt+=1
                started=time.monotonic()
                write_status(folder,state="starting_worker",attempt=attempt)
                try:
                    process=subprocess.Popen([str(worker),"run-production","--config",str(config),
                        "--stop-file",str(marker),"--stored-token"],
                        cwd=config.parent,stdin=subprocess.DEVNULL,stdout=subprocess.PIPE if updater else subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
                    attach(process)
                    if updater:
                        updater.observe(process.stdout)
                    write_status(folder,state="worker_process_running",attempt=attempt,worker_pid=process.pid)
                    while process.poll() is None:
                        if updater and not stopping() and not switch:
                            switch=updater.tick(time.monotonic()-started)
                            if switch:
                                marker.touch(exist_ok=True)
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
                if updater and updater.transition(switch,code):
                    continue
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
            arguments=[argv[i] for i in range(1,argc)]
            if arguments:
                if len(arguments)!=2 or arguments[0]!="provision-token":
                    raise ValueError("Unknown service start arguments")
                from windows.service_provision import provision_server
                code=provision_server(name,arguments[1],worker,config,stop.is_set)
            else:
                code=supervise(worker,config,stop.is_set,lambda:status(SERVICE_STOP_PENDING) if stop.is_set() else None)
        except Exception:
            code=1
        finally:
            try: status(SERVICE_STOPPED,0 if code==0 else 1064)
            except Exception: pass
    table=(Entry*2)(Entry(name,service_main),Entry())
    if not api.StartServiceCtrlDispatcherW(table):
        raise OSError("SCM dispatcher failed")


def main():
    parser=argparse.ArgumentParser(description="ForgeOS Gateway Windows service supervisor")
    parser.add_argument("--config",type=Path)
    parser.add_argument("--provision-token",action="store_true")
    parser.add_argument("--service-name",default="ForgeOSGateway")
    parser.add_argument("--foreground-stop-file",type=Path)
    args=parser.parse_args()
    if not re.fullmatch(r"ForgeOSGateway[A-Za-z0-9_-]{0,48}",args.service_name):
        raise ValueError("Invalid service name")
    if args.provision_token:
        if args.config or args.foreground_stop_file:
            raise ValueError("Provisioning uses the registered service profile")
        if not ctypes.windll.shell32.IsUserAnAdmin():
            raise PermissionError("Administrator elevation required")
        from windows.service_provision import provision_client, read_token
        provision_client(args.service_name,read_token())
        print(json.dumps({"status":"stored","scope":"service_account"}),flush=True)
        return 0
    if args.config is None or not args.config.is_absolute() or args.config.is_symlink() or args.config.name!="commissioning.json":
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
