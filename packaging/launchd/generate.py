"""Emit the current user's BKMSD LaunchAgent plist on stdout."""
import plistlib
import sys
from pathlib import Path

home = Path.home()
if not home.is_absolute():
    sys.exit("HOME must be absolute")

logs = home / "Library/Logs/bkmsd"
agent = {
    "Label": "local.bkmsd.proxy",
    "ProgramArguments": [
        str(home / ".local/bin/bkmsd"),
        "--config",
        str(home / ".config/bkmsd/proxy.toml"),
        "serve",
    ],
    "RunAtLoad": True,
    "KeepAlive": {"SuccessfulExit": False},
    "ThrottleInterval": 15,
    "ExitTimeOut": 30,
    "Umask": 0o077,
    "StandardOutPath": str(logs / "stdout.log"),
    "StandardErrorPath": str(logs / "stderr.log"),
}
sys.stdout.buffer.write(plistlib.dumps(agent))
