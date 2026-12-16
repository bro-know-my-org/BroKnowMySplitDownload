"""Run from the repository root after cargo build --release with python3 tests/npm_proxy.py."""
import io
import os
import random
import subprocess
import tarfile
import tempfile
from pathlib import Path

from package_proxy import SEGMENT, verify

NAME = "bkmsd-fixture-1.0.0.tgz"


def package():
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as archive:
        for name, data in [
            ("package.json", b'{"name":"bkmsd-fixture","version":"1.0.0"}'),
            ("fixture.bin", random.Random(42).randbytes(3 * SEGMENT)),
        ]:
            entry = tarfile.TarInfo("package/" + name)
            entry.size = len(data)
            archive.addfile(entry, io.BytesIO(data))
    return buf.getvalue()


def pack(work, address):
    work.mkdir()
    env = dict(PATH=os.environ["PATH"], HOME=str(work), TMPDIR=str(work),
               NO_PROXY="127.0.0.1", npm_config_userconfig=os.devnull,
               npm_config_globalconfig=str(work / "empty.npmrc"))
    url = address + "/" + NAME
    subprocess.run(["npm", "pack", url, "--cache", work / "npm-cache",
                    "--registry=http://127.0.0.1:1", "--ignore-scripts", "--no-audit",
                    "--no-fund", "--no-update-notifier", "--fetch-retries=0"],
                   cwd=work, env=env, check=True, timeout=20)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        verify(Path(directory), NAME, package(), pack, allow_revalidation=True)
