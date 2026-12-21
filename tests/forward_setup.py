"""Linux PTY smoke test. Never approve changes to the host trust store."""
import sys

if sys.platform != "linux":
    sys.exit("This PTY test requires Linux")
if not __debug__:
    raise RuntimeError("Setup validation requires Python assertions")

from contextlib import closing, ExitStack
import errno
import fcntl
import socket
import hashlib
import http.client
import os
from pathlib import Path
import pty
import re
import select
import ssl
import subprocess
import tempfile
import time

from forward_tls import check_tunnel, make_cert, tls_server

binary = Path(os.environ.get("BKMSD_BINARY", "target/debug/bkmsd")).resolve()


def automatic_origin(stack, directory):
    # Own every localhost endpoint the proxy could select before sending CONNECT.
    addresses = {entry[4][0] for entry in socket.getaddrinfo(
        "localhost", 443, type=socket.SOCK_STREAM)}
    if not addresses or not addresses <= {"127.0.0.1", "::1"}:
        print("Skipping controlled 443 tunnel check: unexpected localhost addresses")
        return False
    try:
        with ExitStack() as servers:
            for address in addresses:
                servers.enter_context(tls_server(directory, "origin", (address, 443)))
            stack.enter_context(servers.pop_all())
            return True
    except OSError as error:
        if error.errno not in (errno.EACCES, errno.EPERM, errno.EADDRINUSE,
                               errno.EADDRNOTAVAIL, errno.EAFNOSUPPORT):
            raise
        print(f"Skipping controlled 443 tunnel check: {error}")
        return False


def check_tls(port, cert, enabled, directory, automatic):
    if enabled:
        with closing(http.client.HTTPSConnection(
                "127.0.0.1", port, timeout=5, context=ssl.create_default_context(cafile=cert))) as client:
            client.set_tunnel("localhost" if automatic else "setup.invalid", 443)
            client.connect()
    else:
        if automatic:
            check_tunnel(port, 443, directory/"origin.pem")
        with tls_server(directory, "origin") as server:
            check_tunnel(port, server.server_port, directory/"origin.pem")


def start(env, *extra, terminal=True, tls=None, client_ca=None, detached=False, port=0, decline=None):
    master, slave = pty.openpty()
    try:
        args = [binary, "forward", "--listen", f"127.0.0.1:{port}", *extra]
        if terminal and not detached:
            # Acquire the PTY in a fresh interpreter, never after fork in a threaded process.
            args = [sys.executable, "-c", "import fcntl,os,sys,termios; "
                    "fcntl.ioctl(0, termios.TIOCSCTTY, 0); os.execv(sys.argv[1], sys.argv[1:])", *args]
        with subprocess.Popen(args, env=env, stdin=slave if terminal else subprocess.DEVNULL,
                              start_new_session=True, stderr=slave) as proc:
            try:
                output = b""
                deadline = time.monotonic() + 8
                while not (match := re.search(rb"Listening on http://127\.0\.0\.1:(\d+)\r?\n", output)):
                    assert proc.poll() is None, (proc.returncode, output)
                    assert time.monotonic() < deadline, output
                    if not select.select([master], [], [], 0.1)[0]:
                        continue
                    output += os.read(master, 4096)
                    if decline and decline in output:
                        os.write(master, b"no\n")
                        decline = None
                if tls is not None:
                    port = int(match[1])
                    check_tls(port, client_ca or env["SSL_CERT_FILE"], tls, Path(env["HOME"]), automatic)
                return output
            finally:
                proc.kill()
    finally:
        os.close(master)
        os.close(slave)


with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
    env = dict(os.environ, HOME=tmp, XDG_DATA_HOME=tmp, BKMSD_LANG="en")
    ca = Path(tmp) / "bkmsd/ca"
    for output in (start(env, detached=True), start(env, terminal=False), start(env, "--tunnel-only"), start(env, "--no-prompt")):
        assert b"Type yes" not in output and b"setup failed" not in output, output
    assert not ca.exists()
    with socket.socket() as previous:
        previous.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        previous.bind(("127.0.0.1", 0))
        previous.listen()
        with socket.create_connection(previous.getsockname(), timeout=5) as peer:
            previous.accept()[0].close()
            assert peer.recv(1) == b""
        reuse_port = previous.getsockname()[1]
    first = start(env, port=reuse_port, decline=b"Type yes to confirm")
    if b"unsupported trust store" in first:
        stores = [
            ("/usr/local/share/ca-certificates", "/usr/sbin/update-ca-certificates"),
            ("/etc/pki/ca-trust/source/anchors", "/usr/bin/update-ca-trust"),
            ("/etc/ca-certificates/trust-source/anchors", "/usr/bin/update-ca-trust"),
        ]
        assert not any(Path(d).is_dir() and Path(tool).is_file() for d, tool in stores), first
        print("No supported Linux trust store. Fallback passed.")
    else:
        assert b"Type yes" in first and b"Cancelled" in first, first
        state = ca / "trust-state"
        assert state.read_text() == "off"
        with tempfile.TemporaryDirectory(dir=tmp) as zh_data:
            zh_env = dict(env, BKMSD_LANG="zh-CN", XDG_DATA_HOME=zh_data)
            prompt = "请输入 yes 确认".encode()
            zh = start(zh_env, decline=prompt)
            for message in (prompt, "默认 no".encode(), "包括凭据".encode(), "已取消。".encode()):
                assert message in zh, zh
            assert (Path(zh_data) / "bkmsd/ca/trust-state").read_text() == "off"
        output = start(env)
        assert b"Type yes" not in output and b"setup failed" not in output, output
        cert = ca / "ca.pem"
        der = ssl.PEM_cert_to_DER_cert(cert.read_text())
        fingerprint = hashlib.sha256(der).hexdigest()
        empty = Path(tmp)/"empty"
        empty.mkdir()
        trusted = dict(env, SSL_CERT_FILE=str(cert), SSL_CERT_DIR=str(empty))
        make_cert(Path(tmp), "origin")
        automatic = automatic_origin(stack, Path(tmp))
        output = start(trusted, tls=False)
        assert b"Type yes" not in output and b"setup failed" not in output, output
        assert state.read_text() == "off"
        state.write_text(fingerprint)
        (ca/"trust.lock").touch(mode=0o400)
        (ca/"trust.lock").chmod(0o400)
        with (ca/"trust.lock").open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_SH)
            assert b"setup failed" not in start(trusted, terminal=False, tls=True)
        assert b"Type yes" not in start(trusted, "--no-prompt", tls=True)
        assert b"Type yes" not in start(trusted, "--tunnel-only", tls=False)
        partial = Path(tmp)/"partial.pem"
        partial.write_bytes(cert.read_bytes() + b"-----BEGIN CERTIFICATE-----\nYWJj\n-----END CERTIFICATE-----\n")
        assert b"setup failed" in start(dict(trusted, SSL_CERT_FILE=str(partial)), "--no-prompt", tls=False)
        assert state.read_text() == fingerprint
        with partial.open("ab") as out:
            out.write((Path(tmp)/"origin.pem").read_bytes())
        assert b"setup failed" not in start(dict(trusted, SSL_CERT_FILE=str(partial)), "--no-prompt", tls=True, client_ca=cert)
        assert b"no longer trusted" in start(dict(trusted, SSL_CERT_FILE=str(Path(tmp)/"origin.pem")), tls=False, client_ca=cert)
        for action in ("install", "remove"):
            pending = f"pending-{action}:{fingerprint}"
            state.write_text(pending)
            output = start(trusted, tls=False)
            assert b"pending" in output and b"Type yes" not in output, output
            assert state.read_text() == pending
        state.write_text("bad fingerprint")
        assert b"saved CA changed" in start(trusted, tls=False)
        print("First-run consent, saved choice and trust fallback passed.")
