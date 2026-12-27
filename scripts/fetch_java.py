"""Download the Eclipse Temurin 21 JRE, verify its checksum and unpack it.

Usage: fetch_java.py <linux|mac> <x64|aarch64> <destination>
"""

import hashlib
import json
import shutil
import sys
import tarfile
import tempfile
import urllib.request
from pathlib import Path

API = "https://api.adoptium.net/v3/assets/latest/21/hotspot?image_type=jre&os={}&architecture={}"


def fetch(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": "python-urllib"})
    with urllib.request.urlopen(request, timeout=300) as response:
        return response.read()


def main(os_name: str, arch: str, destination: str) -> None:
    package = json.loads(fetch(API.format(os_name, arch)))[0]["binary"]["package"]
    archive = fetch(package["link"])
    if hashlib.sha256(archive).hexdigest() != package["checksum"]:
        raise SystemExit("Java download failed its checksum")
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "java.tar.gz"
        path.write_bytes(archive)
        with tarfile.open(path) as tar:
            tar.extractall(Path(tmp) / "out", filter="data")
        # macOS archives nest the runtime under Contents/Home.
        java = next((Path(tmp) / "out").glob("**/bin/java"))
        shutil.copytree(java.parent.parent, destination, symlinks=True)


if __name__ == "__main__":
    main(*sys.argv[1:])
