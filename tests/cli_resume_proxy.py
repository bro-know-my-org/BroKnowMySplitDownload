"""Verify curl and GNU wget resume through a restarted loopback proxy."""
import http.server
import os
import re
import subprocess
import tempfile
import threading
from pathlib import Path

from package_proxy import SEGMENT, Source, proxy

OFFSET = SEGMENT + 137
PROBE = "bytes=0-0"


def check_ranges(requests, size, start_at, stop_at):
    if requests.count(PROBE) != 1:
        raise AssertionError(requests)
    ranges = []
    for request in requests:
        if request == PROBE:
            continue
        match = re.fullmatch(r"bytes=(\d+)-(\d+)", request)
        if not match:
            raise AssertionError(requests)
        ranges.append(tuple(map(int, match.groups())))
    cursor = start_at
    for start, end in sorted(ranges):
        if not (start == cursor and start <= end < size):
            raise AssertionError(requests)
        cursor = end + 1
    if cursor != stop_at:
        raise AssertionError(requests)


COMMANDS = {
    "curl": ["curl", "-q", "--noproxy", "*", "-fsS", "-C", "-", "-o"],
    "wget": ["wget", "--no-config", "--no-proxy", "--max-redirect=0", "-t", "1", "-c", "-O"],
}


class VariantSource(Source):
    def end_headers(self):
        self.send_header("Vary", "User-Agent")
        super().end_headers()

    @property
    def payload(self):
        agent = self.headers["User-Agent"].split("/")[0].lower()
        return self.server.variants[agent]


def verify(root):
    env = dict(PATH=os.environ["PATH"], HOME=str(root), TMPDIR=str(root))
    output = root / "payload.bin"
    size = 5 * SEGMENT + 731
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), VariantSource) as server:
        server.name = output.name
        server.variants = {name: os.urandom(size) for name in COMMANDS}
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            listen = "127.0.0.1:0"
            # Reuse the same URI, ETag, length and cache directory across clients.
            for offset, missing_end in [(OFFSET, size), (OFFSET, OFFSET),
                                        (137, OFFSET), (137, 137)]:
                for name, command in COMMANDS.items():
                    data = server.variants[name]
                    output.write_bytes(data[:offset])
                    with proxy(root, server, listen) as address:
                        listen = address.removeprefix("http://")
                        subprocess.run([*command, output.name, f"{address}/{output.name}"],
                                       cwd=root, env=env, check=True, timeout=30)
                    if output.read_bytes() != data:
                        raise AssertionError((name, offset, server.requests))
                    check_ranges(server.requests, size, offset, missing_end)
        finally:
            server.shutdown()
            thread.join(timeout=5)
    print("curl and wget: isolated variants, exact gaps, warm probes only")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        verify(Path(directory))
