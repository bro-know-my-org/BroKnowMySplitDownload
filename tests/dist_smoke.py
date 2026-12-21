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
import time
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


def drive_windows_console(pid, page):
    # Attach in a detached helper to leave the CI runner's console untouched.
    import ctypes as c
    from ctypes import wintypes as w

    kernel = c.WinDLL("kernel32", use_last_error=True)
    kernel.CreateFileW.restype = w.HANDLE

    def check(ok):
        if not ok:
            raise c.WinError(c.get_last_error())

    def console_handle(name):
        handle = kernel.CreateFileW(name, 0xc0000000, 3, None, 3, 0, None)
        check(handle != w.HANDLE(-1).value)
        return w.HANDLE(handle)

    class ScreenInfo(c.Structure):
        _fields_ = [("size", w._COORD), ("cursor", w._COORD), ("attributes", w.WORD),
                    ("window", w.SMALL_RECT), ("maximum", w._COORD)]

    class KeyEvent(c.Structure):
        # INPUT_RECORD with its union set to KEY_EVENT_RECORD.
        _fields_ = [("type", w.WORD), ("down", w.BOOL), ("repeat", w.WORD),
                    ("key", w.WORD), ("scan", w.WORD), ("char", w.WCHAR),
                    ("modifiers", w.DWORD)]

    check(kernel.AttachConsole(pid))
    deadline = time.monotonic() + 10
    count = w.DWORD()
    while True:
        # Reopen CONOUT$ to follow switches to the alternate screen buffer.
        screen = console_handle("CONOUT$")
        try:
            info = ScreenInfo()
            check(kernel.GetConsoleScreenBufferInfo(screen, c.byref(info)))
            window = info.window
            width = window.Right - window.Left + 1
            row = c.create_unicode_buffer(width)
            lines = []
            for y in range(window.Top, window.Bottom + 1):
                check(kernel.ReadConsoleOutputCharacterW(
                    screen, row, width, w._COORD(window.Left, y), c.byref(count)))
                lines.append(row[:count.value].rstrip())
        finally:
            kernel.CloseHandle(screen)
        # Some hosts repeat a wide glyph in its trailing cell.
        if any(page in line or page in re.sub(r"([^\x00-\x7f])\1", r"\1", line)
               for line in lines):
            break
        require(time.monotonic() < deadline,
                f"Packaged TUI did not render {page!r}: {ascii(lines[:6])}")
        time.sleep(0.05)

    keyboard = console_handle("CONIN$")
    try:
        events = (KeyEvent * 2)(*(KeyEvent(1, down, 1, ord("Q"), 0x10, "q", 0)
                                  for down in (True, False)))
        check(kernel.WriteConsoleInputW(keyboard, events, len(events), c.byref(count)))
        require(count.value == len(events), "Incomplete console input")
    finally:
        kernel.CloseHandle(keyboard)


def verify_windows_tui(exe, cwd, env, language, page):
    startup = subprocess.STARTUPINFO()
    startup.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    startup.wShowWindow = subprocess.SW_HIDE
    with subprocess.Popen([exe, "tui", "--lang", language], cwd=cwd, env=env,
                          creationflags=subprocess.CREATE_NEW_CONSOLE, startupinfo=startup) as proc:
        try:
            subprocess.run([sys.executable, str(Path(__file__).resolve()), "--console",
                            str(proc.pid), page], creationflags=subprocess.DETACHED_PROCESS,
                           stderr=sys.stderr, check=True, timeout=15)
            require(proc.wait(timeout=5) == 0, "Packaged TUI did not exit normally")
        finally:
            if proc.poll() is None:
                proc.kill()


def verify_tui(exe, cwd, env, language, page):
    import fcntl
    import pty
    import select
    import struct
    import termios

    master, slave = pty.openpty()
    proc = None
    try:
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 80, 0, 0))
        proc = subprocess.Popen([exe, "tui", "--lang", language], cwd=cwd, env=env,
                                stdin=slave, stdout=slave, stderr=slave)
        output = bytearray()
        deadline = time.monotonic() + 10
        marker = page.encode("utf-8")
        # Ratatui positions the cursor separately for each wide character.
        controls = re.compile(rb"\x1b\[[0-?]*[ -/]*[@-~]")
        while marker not in controls.sub(b"", output) and proc.poll() is None:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([master], [], [], remaining)[0]:
                break
            output.extend(os.read(master, 65536))
        require(marker in controls.sub(b"", output),
                f"Packaged TUI did not render {page!r}: {output[-512:]!r}")
        os.write(master, b"q")
        require(proc.wait(timeout=5) == 0, "Packaged TUI did not exit normally")
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        os.close(master)
        os.close(slave)


def verify_embedded_ui(exe, cwd, stats_dir):
    cwd.mkdir()
    standalone = cwd / exe.name
    shutil.copy2(exe, standalone)
    env = {**os.environ, "BKMSD_STATS_DIR": str(stats_dir), "TERM": "xterm-256color"}

    def run(*args, language):
        result = subprocess.run([standalone, "--lang", language, *args], cwd=cwd, env=env,
                                check=True, timeout=15, capture_output=True)
        require(not result.stderr, f"Unexpected stderr for {language} {args}: {result.stderr!r}")
        return result.stdout

    for language, help_title, status, page in [
        ("en", "Download or proxy HTTP files", "Database ready", "Overview"),
        ("zh-CN", "下载或代理 HTTP 文件", "数据库就绪", "概览"),
    ]:
        require(run("--help", language=language).decode("utf-8").startswith(help_title),
                f"Missing {language} help in standalone binary")
        require(status in run("status", language=language).decode("utf-8"),
                f"Missing {language} status in standalone binary")
        if os.name == "nt":
            verify_windows_tui(standalone, cwd, env, language, page)
        else:
            verify_tui(standalone, cwd, env, language, page)
    for args in [("status", "--json"), ("stats", "total", "--json"),
                 ("stats", "export", "--format", "csv")]:
        require(run(*args, language="en") == run(*args, language="zh-CN"),
                f"Language changed machine output for {args}")
    require(list(cwd.iterdir()) == [standalone], "Standalone binary created files in its directory")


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
        verify_embedded_ui(exe, root.parent / "standalone", root / "stats-smoke")
    print(f"Smoke test passed for {package.name}")


if __name__ == "__main__":
    if os.name == "nt" and len(sys.argv) == 4 and sys.argv[1] == "--console":
        drive_windows_console(int(sys.argv[2]), sys.argv[3])
        sys.exit(0)
    if len(sys.argv) != 2:
        raise SystemExit("Usage: python3 tests/dist_smoke.py <dist>")
    main(Path(sys.argv[1]))
