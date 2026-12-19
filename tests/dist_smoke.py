"""Offline smoke test for a trusted, locally built bkmsd distribution."""

import hashlib
import http.server
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import threading
import zipfile

from package_proxy import Source


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def unpack(package, root):
    # Copy regular files only, without restoring links or special permissions.
    windows = package.suffix == ".zip"
    with (zipfile.ZipFile(package) if windows else tarfile.open(package, "r:gz")) as archive:
        for entry in archive.infolist() if windows else archive:
            name = entry.filename if windows else entry.name
            parts = name.rstrip("/").split("/")
            require(parts[0] == root.name and not any(p in ("", ".", "..") for p in parts)
                    and "\\" not in name and ":" not in name, f"Unsafe entry: {name}")
            target = root.parent.joinpath(*parts)
            is_dir = entry.is_dir() if windows else entry.isdir()
            if is_dir:
                target.mkdir(parents=True, exist_ok=True)
                continue
            if windows:
                kind = stat.S_IFMT(entry.external_attr >> 16)
                require(kind in (0, stat.S_IFREG), f"Unexpected entry: {name}")
                source = archive.open(entry)
            else:
                require(entry.isfile(), f"Unexpected entry: {name}")
                source = archive.extractfile(entry)
            target.parent.mkdir(parents=True, exist_ok=True)
            with source, target.open("xb") as output:
                shutil.copyfileobj(source, output)
            if not windows:
                target.chmod(entry.mode & 0o777)


def verify_download(run, root):
    # Exercise the extracted binary, including the range scheduler and SHA-256.
    data = b"".join(i.to_bytes(4, "big") for i in range(2048))
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Source) as server:
        server.data, server.name, server.requests = data, "sample.bin", []
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            run("download", f"http://127.0.0.1:{server.server_port}/sample.bin",
                "--threshold", "1", "--segment-size", "4KiB", "--concurrency", "2",
                "--sha256", hashlib.sha256(data).hexdigest(), "--output", "test output.bin")
        finally:
            server.shutdown()
            thread.join(timeout=5)
        require((root / "test output.bin").read_bytes() == data, "Incorrect downloaded bytes")
        require(sorted(server.requests) == ["bytes=0-0", "bytes=0-4095", "bytes=4096-8191"],
                f"Unexpected upstream ranges: {server.requests}")


def main(dist):
    windows = os.name == "nt"
    suffix = ".zip" if windows else ".tar.gz"
    packages = list(dist.glob(f"bkmsd-*{suffix}"))
    require(len(packages) == 1, f"Expected one host package in {dist}, found {packages}")
    package = packages[0]
    with package.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    checksum = package.with_name(package.name + ".sha256").read_text(encoding="utf-8")
    require(checksum.removesuffix("\n") == f"{digest}  {package.name}", "Invalid checksum")
    services = {
        "linux": ["systemd/bkmsd.service", "systemd/bkmsd-forward.service", "systemd/bkmsd-service"],
        "darwin": ["launchd/generate.py"],
        "win32": ["windows/bkmsd-task.ps1"],
    }[sys.platform]
    with tempfile.TemporaryDirectory(prefix="bkmsd smoke ") as tmp:
        root = Path(tmp).resolve() / package.name.removesuffix(suffix)
        unpack(package, root)
        exe = root / ("bkmsd.exe" if windows else "bkmsd")
        config = root / "bkmsd.example.toml"
        for name in ("LICENSE-MIT", "LICENSE-APACHE"):
            original = Path(__file__).resolve().parents[1] / name
            require((root / name).read_bytes() == original.read_bytes(), f"Incorrect {name}")
        for path in [exe, config, root / "INSTALL.md", *(root / "packaging" / s for s in services)]:
            require(path.is_file(), f"Missing {path}")
        require(windows or os.access(exe, os.X_OK), f"Not executable: {exe}")

        def run(*args):
            env = {**os.environ, "BKMSD_STATS_DIR": str(root / "stats-smoke")}
            return subprocess.run([exe, *args], cwd=root, env=env, check=True, timeout=15,
                                  stdout=subprocess.PIPE, text=True).stdout.strip()

        version = run("--version")
        match = re.fullmatch(r"bkmsd (\S+)", version)
        platform = {"linux": r"\w+-linux-[\w.]+", "darwin": "apple-darwin",
                    "win32": r"pc-windows-\w+"}[sys.platform]
        require(match and re.fullmatch(rf"bkmsd-{re.escape(match[1])}-\w+-{platform}", root.name),
                f"{version!r} incompatible with {package.name}")
        if sys.platform == "linux":
            require(os.access(root / "packaging/systemd/bkmsd-service", os.X_OK),
                    "Service manager lost executable permission")
        before = set(root.parent.rglob("*"))
        for command in ("serve", "forward"):
            settings = json.loads(run("--config", config, command, "--check"))
            require(settings["listen"].startswith("127.0.0.1:"), "Unexpected listener")
            added = set(root.parent.rglob("*")) - before
            require(not added, f"{command} --check created {added}")
        verify_download(run, root)
        stats = json.loads(run("stats", "total", "--json"))
        require(stats["schema_version"] == 1 and
                stats["data"]["metrics"]["file_written_bytes"] == 8192,
                "Packaged executable did not persist download statistics")
        status = json.loads(run("status", "--json"))
        require(status["data"]["database"]["state"] == "ready" and
                status["data"]["ipc_state"] == "offline" and not status["data"]["online"],
                "Online or database status is incorrect after the download exits")
    print(f"Smoke test passed for {package.name}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: python3 tests/dist_smoke.py <dist>")
    main(Path(sys.argv[1]))
