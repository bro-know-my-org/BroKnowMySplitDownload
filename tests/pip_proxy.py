"""After cargo build --release, run with a Python containing pip, e.g. python3.12 tests/pip_proxy.py."""
import base64
import hashlib
import io
import os
import random
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

from package_proxy import SEGMENT, verify

NAME = "bkmsd_fixture-1.0.0-py3-none-any.whl"


def wheel():
    info = "bkmsd_fixture-1.0.0.dist-info"
    files = {
        "bkmsd_fixture/fixture.bin": random.Random(42).randbytes(3 * SEGMENT),
        f"{info}/METADATA": b"Metadata-Version: 2.1\nName: bkmsd-fixture\nVersion: 1.0.0\n\n",
        f"{info}/WHEEL": (b"Wheel-Version: 1.0\nGenerator: bkmsd-test\n"
                          b"Root-Is-Purelib: true\nTag: py3-none-any\n"),
    }
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as archive:
        records = []
        for name, data in files.items():
            archive.writestr(name, data)
            digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=")
            records.append(f"{name},sha256={digest.decode()},{len(data)}\n")
        records.append(f"{info}/RECORD,,\n")
        archive.writestr(f"{info}/RECORD", "".join(records))
    return buf.getvalue()


def download(work, origin):
    work.mkdir()
    env = dict(PATH=os.environ["PATH"], HOME=str(work), TMPDIR=str(work),
               NO_PROXY="127.0.0.1", PIP_CONFIG_FILE=os.devnull)
    subprocess.run([sys.executable, "-m", "pip", "download", "--no-deps", "--no-index",
                    "--no-cache-dir", "--disable-pip-version-check", "--no-input",
                    "--retries", "0", "--only-binary=:all:", f"{origin}/{NAME}"],
                   cwd=work, env=env, check=True, timeout=20)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        verify(Path(directory), NAME, wheel(), download)
