"""Loopback-only package client acceptance fixture (Unix)."""
import http.server
import os
import re
import select
import subprocess
import threading
from contextlib import contextmanager
from pathlib import Path

SEGMENT = 65536
BINARY = Path(os.environ.get("BKMSD_BINARY", "target/release/bkmsd")).resolve()


class Source(http.server.BaseHTTPRequestHandler):
    @property
    def payload(self):
        return self.server.data

    def do_GET(self):
        if self.path != "/" + self.server.name:
            return self.send_error(404)
        data = self.payload
        span = self.headers.get("Range")
        if self.headers.get("If-None-Match") == '"fixture-v1"':
            self.server.requests.append("304")
            self.send_response(304)
            self.send_header("ETag", '"fixture-v1"')
            self.end_headers()
            return
        self.server.requests.append(span or "full")
        start, end = 0, len(data) - 1
        if span:
            match = re.fullmatch(r"bytes=(\d+)-(\d*)", span)
            if not match:
                return self.send_error(416)
            start = int(match[1])
            end = min(end, int(match[2] or end))
            if start > end:
                return self.send_error(416)
        self.send_response(206 if span else 200)
        if span:
            self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("ETag", '"fixture-v1"')
        self.send_header("Cache-Control", "public, max-age=3600")
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(end - start + 1))
        self.end_headers()
        self.wfile.write(data[start:end + 1])


@contextmanager
def proxy(root, server, listen="127.0.0.1:0"):
    env = dict(PATH=os.environ["PATH"], HOME=str(root), TMPDIR=str(root))
    args = [BINARY, "serve", "--listen", listen, "--threshold", "1",
            "--segment-size", str(SEGMENT), "--cache-dir", root / "persistent",
            "--upstream", f"http://127.0.0.1:{server.server_port}"]
    server.requests = []
    with subprocess.Popen(args, cwd=root, env=env, stderr=subprocess.PIPE, text=True) as proxy:
        try:
            if not select.select([proxy.stderr], [], [], 5)[0]:
                raise TimeoutError("bkmsd startup")
            line = proxy.stderr.readline().strip()
            if not re.fullmatch(r"Listening on http://127\.0\.0\.1:\d+", line):
                raise RuntimeError(line)
            yield line.split()[-1]
        finally:
            proxy.terminate()
            try:
                proxy.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proxy.kill()
                proxy.wait()
                raise


def verify(root, name, data, download, *, allow_revalidation=False):
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Source) as server:
        server.name, server.data = name, data
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with proxy(root, server) as address:
                download(root / "cold", address)
            cold = server.requests
            with proxy(root, server, address.removeprefix("http://")) as restarted:
                download(root / "warm", restarted)
            warm = server.requests
        finally:
            server.shutdown()
            thread.join(timeout=5)
    for phase in ["cold", "warm"]:
        if (root / phase / name).read_bytes() != data:
            raise AssertionError(f"{phase} package mismatch")
    probe = "bytes=0-0"
    payload = [f"bytes={i}-{min(i + SEGMENT, len(data)) - 1}"
               for i in range(0, len(data), SEGMENT)]
    for requests, expected in [(warm, [probe]), (cold, [probe, *payload])]:
        # npm may revalidate its local copy independently of the proxy.
        actual = [r for r in requests if not (allow_revalidation and r == "304")]
        if sorted(actual) != sorted(expected):
            raise AssertionError(f"Expected cold payload + probe, warm probe only. {cold=} {warm=}")
    print(f"Verified {len(data)} bytes twice, cold payload + probe, warm probe only; "
          f"conditional 304s: cold={cold.count('304')} warm={warm.count('304')}")
