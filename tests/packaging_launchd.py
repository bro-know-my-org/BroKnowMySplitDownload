"""Check the generated LaunchAgent without loading it."""
import os
import plistlib
import subprocess
import sys
import tempfile
from pathlib import Path

with tempfile.TemporaryDirectory(prefix="BKMSD & test ") as directory:
    home = Path(directory)
    path = home / "local.bkmsd.proxy.plist"
    path.write_bytes(subprocess.check_output(
        [sys.executable, "packaging/launchd/generate.py"],
        env={**os.environ, "HOME": directory},
    ))
    if sys.platform == "darwin":
        subprocess.run(["plutil", "-lint", str(path)], check=True)
    agent = plistlib.loads(path.read_bytes())
    assert agent["Label"] == path.stem
    assert agent["ProgramArguments"] == [
        str(home / ".local/bin/bkmsd"),
        "--config",
        str(home / ".config/bkmsd/proxy.toml"),
        "serve",
    ]
    logs = home / "Library/Logs/bkmsd"
    assert agent["StandardOutPath"] == str(logs / "stdout.log")
    assert agent["StandardErrorPath"] == str(logs / "stderr.log")
    assert agent["Umask"] == 0o077
    assert agent["RunAtLoad"] is True
    assert agent["KeepAlive"] == {"SuccessfulExit": False}
