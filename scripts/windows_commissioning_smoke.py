"""Exercise the frozen commissioning CLI against disposable encrypted local services."""
import argparse
import asyncio
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import ipaddress
import json
from pathlib import Path
import socket
import ssl
import subprocess
import tempfile
import threading

from asyncua import Server, ua
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID, ExtendedKeyUsageOID


def make_certificate(root, label, uri):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, label)])
    now = datetime.now(timezone.utc)
    cert = (x509.CertificateBuilder().subject_name(subject).issuer_name(subject)
            .public_key(key.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(now-timedelta(days=1)).not_valid_after(now+timedelta(days=1))
            .add_extension(x509.SubjectAlternativeName([x509.UniformResourceIdentifier(uri),
                x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]), critical=False)
            .add_extension(x509.BasicConstraints(ca=True,path_length=None), critical=True)
            .add_extension(x509.KeyUsage(digital_signature=True,content_commitment=True,
                key_encipherment=True,data_encipherment=True,key_agreement=False,
                key_cert_sign=True,crl_sign=True,encipher_only=None,decipher_only=None), critical=True)
            .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH,
                ExtendedKeyUsageOID.CLIENT_AUTH]), critical=False)
            .sign(key, hashes.SHA256()))
    cert_path, key_path = root/(label+".pem"), root/(label+"-key.pem")
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(key.private_bytes(serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    return cert_path, key_path


class Ready(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/ready":
            self.send_error(404)
            return
        body = b'{"status":"ok","database":"connected"}'
        self.send_response(200)
        self.send_header("Content-Type","application/json")
        self.send_header("Content-Length",str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self,*args):
        pass


async def run(exe, report):
    evidence = {"passed": False}
    try:
        with tempfile.TemporaryDirectory(prefix="forgeos-secure-") as d:
            root = Path(d).resolve()
            server_cert, server_key = make_certificate(root, "server", "urn:freeopcua:python:server")
            client_cert, client_key = make_certificate(root, "client", "urn:forgeos:test:gateway")
            wrong_cert, _ = make_certificate(root, "wrong", "urn:wrong")
            https_cert, https_key = make_certificate(root, "https", "urn:forgeos:test:https")
            with socket.socket() as sock:
                sock.bind(("127.0.0.1",0))
                port = sock.getsockname()[1]
            server = Server()
            await server.init()
            server.set_endpoint(f"opc.tcp://127.0.0.1:{port}/secure/")
            await server.load_certificate(str(server_cert))
            await server.load_private_key(str(server_key))
            server.set_security_policy([ua.SecurityPolicyType.Basic256Sha256_SignAndEncrypt])
            ns = await server.register_namespace("urn:forgeos:fixture")
            node = await server.nodes.objects.add_variable(ua.NodeId("temperature",ns),
                "temperature", 700.0)
            httpd = ThreadingHTTPServer(("127.0.0.1",0), Ready)
            tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            tls.load_cert_chain(https_cert, https_key)
            httpd.socket = tls.wrap_socket(httpd.socket, server_side=True)
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            profile = {"tenant_id":"test-tenant", "factory_id":"test-factory", "gateway_id":"test-gateway",
                "endpoint":f"opc.tcp://127.0.0.1:{port}/secure/",
                "backend_url":f"https://127.0.0.1:{httpd.server_port}",
                "application_uri":"urn:forgeos:test:gateway", "client_certificate":str(client_cert),
                "client_private_key":str(client_key), "server_certificate":str(server_cert),
                "https_ca_file":str(https_cert), "poll_interval_seconds":2,
                "machines":[{"machine_id":"fixture-furnace","tags":[
                    {"name":"temperature_actual","node_id":node.nodeid.to_string()}]}]}
            try:
                async with server:
                    async def check(name, changes, success=False):
                        path = root/(name+".json")
                        path.write_text(json.dumps({**profile, **changes}), encoding="utf-8")
                        p = await asyncio.to_thread(subprocess.run,
                            [str(exe),"commissioning-preflight","--config",str(path)],
                            cwd=root, capture_output=True,text=True,timeout=85)
                        if success:
                            assert p.returncode==0, (name,p.stdout[-1000:],p.stderr[-1000:])
                            data=json.loads(p.stdout.strip().splitlines()[-1])
                            assert data["status"]=="passed" and data["tags_read"]==1
                            assert data["opcua_sign_and_encrypt"] and data["server_certificate_pinned"]
                            assert data["https_readiness"] and not data["ingestion_started"]
                            assert not data["gateway_auth_verified"]
                            evidence["positive"]=data
                        else:
                            assert p.returncode!=0, (name,p.stdout[-1000:])
                            evidence[name]=True
                    await check("valid",{},True)
                    await check("wrong_opcua_pin",{"server_certificate":str(wrong_cert)})
                    await check("wrong_https_ca",{"https_ca_file":str(wrong_cert)})
                    await check("https_hostname_mismatch",{"backend_url":f"https://localhost:{httpd.server_port}"})
                    await check("plaintext_http_refused",{"backend_url":f"http://127.0.0.1:{httpd.server_port}"})
                    await check("missing_tag",{"machines":[{"machine_id":"fixture-furnace","tags":[
                        {"name":"temperature_actual","node_id":f"ns={ns};s=missing"}]}]})
                    await check("secret_field_refused",{"gateway_token":"synthetic-not-a-real-token"})
                    assert await node.read_value()==700.0
                    assert not (root/"gateway.sqlite3").exists()
                    evidence["no_ingestion_or_queue"]=True
                    evidence["passed"]=True
            finally:
                httpd.shutdown()
                httpd.server_close()
                thread.join(timeout=5)
    finally:
        report.write_text(json.dumps(evidence),encoding="utf-8")
        print(json.dumps(evidence))


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--exe",type=Path,required=True)
    p.add_argument("--report",type=Path,required=True)
    args=p.parse_args()
    asyncio.run(run(args.exe.resolve(),args.report.resolve()))
