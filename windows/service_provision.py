"""Administrator-to-service, one-shot credential provisioning over a local ACL-protected pipe."""
from __future__ import annotations

import ctypes
from ctypes import wintypes
import getpass
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import uuid
import warnings

HANDLE=wintypes.HANDLE
DWORD=wintypes.DWORD
BOOL=wintypes.BOOL
INVALID=ctypes.c_void_p(-1).value


class SecurityAttributes(ctypes.Structure):
    _fields_=[("nLength",DWORD),("lpSecurityDescriptor",ctypes.c_void_p),("bInheritHandle",BOOL)]


class StatusProcess(ctypes.Structure):
    _fields_=[(k,DWORD) for k in ("service_type","state","accepted","exit_code","specific_exit",
                                  "checkpoint","wait_hint","pid","flags")]


def winapi():
    k=ctypes.WinDLL("kernel32",use_last_error=True)
    a=ctypes.WinDLL("advapi32",use_last_error=True)
    for obj,name,args,result in [
        (k,"CreateNamedPipeW",[wintypes.LPCWSTR,DWORD,DWORD,DWORD,DWORD,DWORD,DWORD,ctypes.POINTER(SecurityAttributes)],HANDLE),
        (k,"ConnectNamedPipe",[HANDLE,ctypes.c_void_p],BOOL),
        (k,"DisconnectNamedPipe",[HANDLE],BOOL),
        (k,"CreateFileW",[wintypes.LPCWSTR,DWORD,DWORD,ctypes.c_void_p,DWORD,DWORD,HANDLE],HANDLE),
        (k,"GetNamedPipeServerProcessId",[HANDLE,ctypes.POINTER(DWORD)],BOOL),
        (k,"ReadFile",[HANDLE,ctypes.c_void_p,DWORD,ctypes.POINTER(DWORD),ctypes.c_void_p],BOOL),
        (k,"WriteFile",[HANDLE,ctypes.c_void_p,DWORD,ctypes.POINTER(DWORD),ctypes.c_void_p],BOOL),
        (k,"CloseHandle",[HANDLE],BOOL),
        (k,"LocalFree",[ctypes.c_void_p],ctypes.c_void_p),
        (a,"ConvertStringSecurityDescriptorToSecurityDescriptorW",[wintypes.LPCWSTR,DWORD,ctypes.POINTER(ctypes.c_void_p),ctypes.POINTER(DWORD)],BOOL),
        (a,"OpenSCManagerW",[wintypes.LPCWSTR,wintypes.LPCWSTR,DWORD],HANDLE),
        (a,"OpenServiceW",[HANDLE,wintypes.LPCWSTR,DWORD],HANDLE),
        (a,"QueryServiceStatusEx",[HANDLE,ctypes.c_int,ctypes.c_void_p,DWORD,ctypes.POINTER(DWORD)],BOOL),
        (a,"CloseServiceHandle",[HANDLE],BOOL),
        (a,"StartServiceW",[HANDLE,DWORD,ctypes.POINTER(wintypes.LPCWSTR)],BOOL),
    ]:
        f=getattr(obj,name);f.argtypes=args;f.restype=result
    return k,a


def pipe_name(service, nonce):
    if not re.fullmatch(r"ForgeOSGateway[A-Za-z0-9_-]{0,48}",service) or not re.fullmatch(r"[0-9a-f]{32}",nonce):
        raise ValueError("Invalid provisioning identity")
    return r"\\.\pipe\ForgeOS-provision-"+service+"-"+nonce


def valid_token(value):
    if not isinstance(value,str) or not 1<=len(value)<=1024 or not value.isascii() or any(not 33<=ord(c)<=126 for c in value):
        raise ValueError("Invalid token")
    return value


def provision_server(service,nonce,worker,config,stopping):
    k,a=winapi()
    descriptor=ctypes.c_void_p()
    # Only elevated administrators and SYSTEM can connect. The service creates
    # the server handle itself. Remote clients are rejected by the pipe mode.
    if not a.ConvertStringSecurityDescriptorToSecurityDescriptorW(
            "D:P(A;;GA;;;SY)(A;;GA;;;BA)",1,ctypes.byref(descriptor),None):
        raise OSError("Pipe security descriptor failed")
    attributes=SecurityAttributes(ctypes.sizeof(SecurityAttributes),descriptor,False)
    try:
        handle=k.CreateNamedPipeW(pipe_name(service,nonce),0x00080001,0x00000009,1,2048,2048,0,ctypes.byref(attributes))
    finally:
        k.LocalFree(descriptor)
    if not handle or handle==INVALID:
        raise OSError("Cannot create exclusive provisioning pipe")
    received=bytearray()
    try:
        deadline=time.monotonic()+60
        connected=False
        while not stopping() and time.monotonic()<deadline:
            if not connected:
                if k.ConnectNamedPipe(handle,None) or ctypes.get_last_error()==535:
                    connected=True
                elif ctypes.get_last_error() not in (536,232,231):
                    raise OSError("Pipe connection failed")
            else:
                buffer=ctypes.create_string_buffer(1026)
                count=DWORD()
                if k.ReadFile(handle,buffer,len(buffer),ctypes.byref(count),None):
                    received.extend(buffer.raw[:count.value])
                    ctypes.memset(buffer,0,len(buffer))
                    if len(received)>1025:
                        raise ValueError("Credential frame too long")
                    if b"\n" in received:
                        if not received.endswith(b"\n") or received.count(b"\n")!=1:
                            raise ValueError("Invalid credential frame")
                        token=valid_token(received[:-1].decode("ascii"))
                        result=subprocess.run([str(worker),"credential-store","--config",str(config)],
                            input=token+"\n",encoding="ascii",stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,
                            timeout=30,cwd=config.parent,creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
                        return 0 if result.returncode==0 else 1
                elif ctypes.get_last_error() not in (232,233,536):
                    raise OSError("Credential pipe read failed")
            time.sleep(.1)
        return 1
    finally:
        for i in range(len(received)): received[i]=0
        k.DisconnectNamedPipe(handle)
        k.CloseHandle(handle)


def query(a,service):
    state=StatusProcess();needed=DWORD()
    if not a.QueryServiceStatusEx(service,0,ctypes.byref(state),ctypes.sizeof(state),ctypes.byref(needed)):
        raise OSError("Cannot query service")
    return state


def provision_client(name,token):
    """The SCM registration is trusted; verify the pipe server PID before sending."""
    token=valid_token(token)
    nonce=uuid.uuid4().hex
    address=pipe_name(name,nonce)
    k,a=winapi()
    scm=a.OpenSCManagerW(None,None,1)
    if not scm: raise OSError("Cannot open SCM")
    service=None
    try:
        service=a.OpenServiceW(scm,name,0x14)  # SERVICE_START | SERVICE_QUERY_STATUS
        if not service: raise OSError("Cannot open service")
        if query(a,service).state!=1:
            raise ValueError("Service must be stopped before provisioning")
        args=(wintypes.LPCWSTR*2)("provision-token",nonce)
        if not a.StartServiceW(service,2,args):
            raise OSError("Cannot start provisioning service")
        deadline=time.monotonic()+60
        sent=False
        while time.monotonic()<deadline:
            status=query(a,service)
            if status.state==1:
                raise OSError("Provisioning service exited before transfer")
            if status.state==4 and status.pid:
                # SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION: the server
                # must not impersonate the administrator who is provisioning.
                handle=k.CreateFileW(address,0x40000080,0,None,3,0x00110000,None)
                if handle and handle!=INVALID:
                    try:
                        pid=DWORD()
                        if not k.GetNamedPipeServerProcessId(handle,ctypes.byref(pid)) or pid.value!=status.pid:
                            raise OSError("Unexpected provisioning pipe server")
                        buffer=ctypes.create_string_buffer((token+"\n").encode("ascii"))
                        count=DWORD()
                        try:
                            if not k.WriteFile(handle,buffer,len(token)+1,ctypes.byref(count),None) or count.value!=len(token)+1:
                                raise OSError("Credential transfer failed")
                        finally:
                            ctypes.memset(buffer,0,len(buffer))
                        sent=True
                        # Keep the pipe open until the service consumes the frame.
                        until=time.monotonic()+45
                        while time.monotonic()<until:
                            current=query(a,service)
                            if current.state==1:
                                if current.exit_code!=0:
                                    raise OSError("Credential rejected by service")
                                return
                            time.sleep(.2)
                        raise TimeoutError("Credential provisioning did not finish")
                    finally:
                        k.CloseHandle(handle)
            time.sleep(.2)
        if not sent: raise TimeoutError("Provisioning pipe unavailable")
    finally:
        if service: a.CloseServiceHandle(service)
        a.CloseServiceHandle(scm)


def read_token():
    if sys.stdin.isatty():
        with warnings.catch_warnings():
            warnings.simplefilter("error",getpass.GetPassWarning)
            return valid_token(getpass.getpass("Gateway token: "))
    return valid_token(sys.stdin.readline(1026).rstrip("\r\n"))
