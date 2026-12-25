"""Offline release signing. The private key is never included in a pilot."""
import hashlib
import json
import os
from pathlib import Path
import sys
import zipfile
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from windows.credential_store import _crypt

keyfile = Path(os.environ["LOCALAPPDATA"])/"ForgeOS"/"signing"/"pilot-v1.dpapi"
salt = b"ForgeOS-pilot-updates-v1"
pin = Path(__file__).with_name("release_pin.py")


def main(seq, output, service=False):
    output.mkdir(exist_ok=True)
    if seq == 0 and not keyfile.exists() and not pin.exists():
        keyfile.parent.mkdir(parents=True, exist_ok=True)
        secret = Ed25519PrivateKey.generate()
        with keyfile.open("xb") as f:
            f.write(_crypt(secret.private_bytes_raw(), salt))
        pin.write_text('PUBLIC = "'+secret.public_key().public_bytes_raw().hex()+'"\n')
    from windows.release_pin import PUBLIC
    key = Ed25519PrivateKey.from_private_bytes(_crypt(keyfile.read_bytes(),salt,True))
    if key.public_key().public_bytes_raw().hex()!=PUBLIC or not 0 <= seq < 2**31:
        raise ValueError("Wrong signing identity or sequence")
    digest = ""
    if seq:
        root = Path("dist/ForgeOS-Gateway")
        package = output/f"service-{seq}.zip" if service else output/f"{seq}.zip"
        with zipfile.ZipFile(package,"x",zipfile.ZIP_DEFLATED) as z:
            z.write(root/"ForgeOS-Gateway.exe","ForgeOS-Gateway.exe")
            for p in sorted((root/"_internal").rglob("*")):
                if p.is_file():
                    z.write(p,p.relative_to(root))
        digest = hashlib.sha256(package.read_bytes()).hexdigest()
    channel = "service" if service else "local"
    payload = f"forgeos-{channel}-win64-v1:{seq}:{digest}".encode()
    data = dict(sequence=seq,sha256=digest,signature=key.sign(payload).hex())
    (output/("service.json" if service else "latest.json")).write_text(json.dumps(data))


if __name__ == "__main__":
    main(int(sys.argv[1]), Path(sys.argv[2]), "--service" in sys.argv)
