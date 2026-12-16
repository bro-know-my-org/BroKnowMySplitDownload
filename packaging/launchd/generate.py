"""Emit the current user's BKMSD LaunchAgent plist on stdout."""
import argparse
import plistlib
import sys
from pathlib import Path

parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
parser.add_argument("--forward", action="store_true", help="generate the forward proxy agent")
forward = parser.parse_args().forward
name = "forward" if forward else "proxy"
log_prefix = "forward." if forward else ""

home = Path.home()
if not home.is_absolute():
    sys.exit("HOME must be absolute")

logs = home / "Library/Logs/bkmsd"
agent = {
    "Label": f"local.bkmsd.{name}",
    "ProgramArguments": [
        str(home / ".local/bin/bkmsd"),
        "--config",
        str(home / f".config/bkmsd/{name}.toml"),
        "forward" if forward else "serve",
    ],
    "RunAtLoad": True,
    "KeepAlive": {"SuccessfulExit": False},
    "ThrottleInterval": 15,
    "ExitTimeOut": 30,
    "Umask": 0o077,
    "StandardOutPath": str(logs / f"{log_prefix}stdout.log"),
    "StandardErrorPath": str(logs / f"{log_prefix}stderr.log"),
}
sys.stdout.buffer.write(plistlib.dumps(agent))
