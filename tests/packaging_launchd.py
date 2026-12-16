"""Check the generated LaunchAgent without loading it."""
import os
import plistlib
import subprocess
import sys
import tempfile
from pathlib import Path


def check_agent(home, flags, name, command, log_prefix):
    path = home / f"local.bkmsd.{name}.plist"
    path.write_bytes(subprocess.check_output(
        [sys.executable, "packaging/launchd/generate.py", *flags],
        env={**os.environ, "HOME": str(home)},
    ))
    if sys.platform == "darwin":
        subprocess.run(["plutil", "-lint", str(path)], check=True)
    agent = plistlib.loads(path.read_bytes())
    assert agent["Label"] == path.stem
    assert agent["ProgramArguments"] == [
        str(home / ".local/bin/bkmsd"),
        "--config",
        str(home / f".config/bkmsd/{name}.toml"),
        command,
    ]
    logs = home / "Library/Logs/bkmsd"
    assert agent["StandardOutPath"] == str(logs / f"{log_prefix}stdout.log")
    assert agent["StandardErrorPath"] == str(logs / f"{log_prefix}stderr.log")
    assert agent["Umask"] == 0o077
    assert agent["RunAtLoad"] is True
    assert agent["KeepAlive"] == {"SuccessfulExit": False}


with tempfile.TemporaryDirectory(prefix="BKMSD & test ") as directory:
    home = Path(directory)
    check_agent(home, [], "proxy", "serve", "")
    check_agent(home, ["--forward"], "forward", "forward", "forward.")
