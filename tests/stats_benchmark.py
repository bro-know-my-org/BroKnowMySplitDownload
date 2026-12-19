#!/usr/bin/env python3
"""Measure BKMSD statistics overhead on Linux using only the Python standard library."""

import argparse
import http.client
import json
import math
import os
import re
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from statistics import median
from threading import Lock, Thread


class OriginHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def do_GET(self):
        payload = self.server.payload
        requested_range = self.headers.get("Range")
        with self.server.lock:
            self.server.requests[requested_range] += 1
        span = re.fullmatch(r"bytes=(\d+)-(\d+)", requested_range or "")
        if span:
            start, end = map(int, span.groups())
            if not 0 <= start <= end < len(payload):
                self.send_error(416)
                return
            self.send_response(206)
            self.send_header("Content-Range", f"bytes {start}-{end}/{len(payload)}")
            payload = memoryview(payload)[start:end + 1]
        else:
            if self.server.require_ranges:
                self.send_error(400, "Expected segmented upstream requests")
                return
            self.send_response(200)
        self.send_header("ETag", '"bkmsd-benchmark-fixture"')
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *_args):
        pass


@contextmanager
def origin(payload_bytes, concurrency, require_ranges):
    # Set the accept backlog before activating the listening socket.
    with ThreadingHTTPServer(("127.0.0.1", 0), OriginHandler, bind_and_activate=False) as server:
        server.payload = b"x" * payload_bytes
        server.request_queue_size = max(32, concurrency * 4)
        server.require_ranges = require_ranges
        server.lock = Lock()
        server.requests = Counter()
        server.server_bind()
        server.server_activate()
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


def query(binary, config, args, timeout):
    result = subprocess.run([str(binary), "--config", str(config), *args, "--json"],
                            capture_output=True, text=True, check=True, timeout=timeout)
    return json.loads(result.stdout)["data"]


@contextmanager
def proxy(binary, mode, root, upstream, args):
    directory = root / "stats"
    command = [str(binary)]
    if args.accelerated:
        command.extend(["--threshold", "1", "--segment-size", "1MiB", "--no-progressive"])
    else:
        command.append("--no-accelerate")
    if mode != "baseline":
        config = root / "bkmsd.toml"
        config.write_text(
            f'[stats]\nmode="{mode}"\ndirectory={json.dumps(str(directory), ensure_ascii=False)}\n'
            "flush_secs=1\nsample_secs=1\nrecord_filenames=false\n",
            encoding="utf-8",
        )
        command.extend(["--config", str(config)])
    command.extend(["serve", "--listen", "127.0.0.1:0", "--upstream", upstream])
    env = dict(os.environ, BKMSD_STATS_DIR=str(directory), TOKIO_WORKER_THREADS=str(args.proxy_threads))
    log = root / "stderr.log"
    with log.open("wb") as stderr, subprocess.Popen(
        command, cwd=root, env=env, stdout=subprocess.DEVNULL, stderr=stderr
    ) as process:
        try:
            deadline = time.monotonic() + args.timeout
            while process.poll() is None and time.monotonic() < deadline:
                match = re.search(r"^Listening on http://(127\.0\.0\.1:\d+)\n", log.read_text(errors="replace"), re.M)
                if match:
                    break
                time.sleep(0.025)
            else:
                raise RuntimeError(f"{mode} did not start:\n{log.read_text(errors='replace')}")
            if mode != "baseline":
                database_state, storage_state = ("absent", "disabled") if mode == "off" else ("ready", "ready")
                while process.poll() is None and time.monotonic() < deadline:
                    status = query(binary, config, ["status"], max(1, deadline-time.monotonic()))
                    instance = next((row for row in status["instances"] if row["pid"] == process.pid), None)
                    if instance and instance["mode"] != mode:
                        raise RuntimeError(f"requested {mode} but the proxy reported {instance['mode']}")
                    if instance and instance["storage"] == storage_state and status["database"]["state"] == database_state:
                        break
                    time.sleep(0.025)
                else:
                    raise RuntimeError(f"{mode} statistics database or live monitor did not become ready")
            yield process.pid, match[1], directory
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=args.timeout)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    raise
        if process.returncode:
            raise RuntimeError(f"{mode} exited with {process.returncode}:\n{log.read_text(errors='replace')}")


def process_usage(pid):
    # The parenthesized command may contain spaces. Fields after it begin at field 3.
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
    cpu_seconds = (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
    rss_bytes = int(fields[21]) * os.sysconf("SC_PAGE_SIZE")
    return cpu_seconds, rss_bytes


def database_bytes(directory):
    # Include the SQLite WAL and shared memory files while the process is running.
    size = 0
    for suffix in ("", "-wal", "-shm"):
        try:
            size += (directory / f"traffic.sqlite3{suffix}").stat().st_size
        except FileNotFoundError:
            pass
    return size


def transfer(address, count, args):
    connections = min(count, args.concurrency)
    per_connection, remainder = divmod(count, connections)

    def worker(request_count):
        conn = http.client.HTTPConnection(address, timeout=args.timeout)
        buffer = bytearray(min(65536, args.payload_bytes))
        received = 0
        try:
            for _ in range(request_count):
                conn.request("GET", "/payload.bin")
                with conn.getresponse() as response:
                    if response.status != 200 or response.length != args.payload_bytes:
                        raise RuntimeError(f"unexpected origin response: {response.status}, {response.length} bytes")
                    size = 0
                    while chunk := response.readinto(buffer):
                        size += chunk
                    if size != args.payload_bytes:
                        raise RuntimeError(f"received {size} of {args.payload_bytes} bytes")
                    received += size
        finally:
            conn.close()
        return received

    with ThreadPoolExecutor(max_workers=connections) as pool:
        start = time.perf_counter()
        received = sum(pool.map(worker, (
            per_connection + (index < remainder) for index in range(connections)
        )))
        return received, time.perf_counter() - start


def measure(binary, mode, server, args):
    upstream = f"http://127.0.0.1:{server.server_port}"
    with server.lock:
        before_requests = server.requests.copy()
    expected = args.warmup_requests + args.requests
    with tempfile.TemporaryDirectory(prefix=f"bkmsd-stats-{mode}-") as directory:
        with proxy(binary, mode, Path(directory).resolve(), upstream, args) as (pid, address, stats):
            initial_db = database_bytes(stats)
            idle_start = time.monotonic()
            cpu_start, rss_start = process_usage(pid)
            time.sleep(args.idle_secs)
            cpu_end, rss_end = process_usage(pid)
            idle_elapsed = time.monotonic() - idle_start

            if args.warmup_requests:
                transfer(address, args.warmup_requests, args)
            received, elapsed = transfer(address, args.requests, args)
            time.sleep(args.settle_secs)
            live_db = database_bytes(stats)

        final_db = database_bytes(stats)
        with server.lock:
            upstream_requests = server.requests - before_requests
        if args.accelerated:
            segment_size = 1 << 20
            spans = range(0, args.payload_bytes, segment_size)
            expected_requests = {"bytes=0-0": expected}
            expected_requests.update({
                f"bytes={start}-{min(start + segment_size, args.payload_bytes) - 1}": expected
                for start in spans
            })
        else:
            expected_requests = {None: expected}
        if upstream_requests != expected_requests:
            raise RuntimeError(f"{mode} upstream observed {dict(upstream_requests)}, expected {expected_requests}")
        if mode in {"basic", "detailed"}:
            summary = query(binary, Path(directory) / "bkmsd.toml", ["stats", "total"], args.timeout)
            actual = summary["metrics"]["logical_requests"]
            if actual != expected:
                raise RuntimeError(f"{mode} persisted {actual} of {expected} logical requests")
            if summary["metrics"]["dropped_records"]:
                raise RuntimeError(f"{mode} dropped statistics under the measured load")
            analytics = query(binary, Path(directory) / "bkmsd.toml", ["stats", "acceleration"], args.timeout)
            tasks = analytics["totals"]["tasks"]
            if tasks != expected:
                raise RuntimeError(f"{mode} aggregated {tasks} of {expected} downloads")
            if mode == "detailed":
                history = query(binary, Path(directory) / "bkmsd.toml",
                                ["stats", "export", "--dataset", "history", "--format", "json"], args.timeout)
                if len(history) != expected:
                    raise RuntimeError(f"{mode} persisted {len(history)} of {expected} download records")
                if any(row["outcome"] != "completed" or row["delivered_bytes"] != args.payload_bytes
                       for row in history):
                    raise RuntimeError(f"{mode} persisted incorrect download outcomes or byte counts")
            if args.accelerated and summary["metrics"]["accelerated_tasks"] != expected:
                raise RuntimeError(f"{mode} did not accelerate all measured downloads")

        return {
            "received_bytes": received,
            "elapsed_secs": elapsed,
            "throughput_mib_per_sec": received / (1 << 20) / elapsed,
            "idle_cpu_percent_of_one_core": 100 * (cpu_end - cpu_start) / idle_elapsed,
            "idle_rss_bytes": round((rss_start + rss_end) / 2),
            "database_growth_bytes": live_db - initial_db,
            "database_live_bytes": live_db,
            "database_after_shutdown_bytes": final_db,
            "upstream_probe_requests": upstream_requests["bytes=0-0"],
            "upstream_segment_requests": sum(upstream_requests.values())
            - upstream_requests[None] - upstream_requests["bytes=0-0"],
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", required=True, type=Path, help="baseline release executable")
    parser.add_argument("--candidate", required=True, type=Path, help="release executable with stats")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--accelerated", action="store_true", help="benchmark validated byte ranges (use payloads larger than 1 MiB)")
    parser.add_argument("--requests", type=int, default=720, help="measured requests per run")
    parser.add_argument("--warmup-requests", type=int, default=32)
    parser.add_argument("--concurrency", type=int, default=8, help="simultaneous HTTP clients")
    parser.add_argument("--proxy-threads", type=int, default=4, help="Tokio worker threads")
    parser.add_argument("--payload-bytes", type=int, default=256 * 1024)
    parser.add_argument("--idle-secs", type=float, default=3, help="idle measurement before warmup")
    parser.add_argument("--settle-secs", type=float, default=2, help="wait for periodic flushes after load")
    parser.add_argument("--timeout", type=float, default=20, help="seconds per socket operation or process startup/shutdown")
    args = parser.parse_args()
    for name, value in vars(args).items():
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            allow_zero = name in {"warmup_requests", "settle_secs"}
            if not math.isfinite(value) or value < 0 or (value == 0 and not allow_zero):
                parser.error(f"invalid --{name.replace('_', '-')}: {value}")
    if args.accelerated and args.payload_bytes <= 1 << 20:
        parser.error("--accelerated requires a payload larger than 1 MiB")
    if not Path("/proc/self/stat").is_file():
        parser.error("Linux /proc is required to measure per-process CPU and RSS")

    binaries = {name: getattr(args, name).resolve() for name in ("baseline", "candidate")}
    metadata = {}
    for name, binary in binaries.items():
        if not binary.is_file() or not os.access(binary, os.X_OK):
            parser.error(f"--{name} is not an executable file: {binary}")
        version = subprocess.run(
            [str(binary), "--version"], capture_output=True, text=True, check=True, timeout=args.timeout
        ).stdout.strip()
        metadata[name] = {"path": str(binary), "version": version, "binary_bytes": binary.stat().st_size}

    modes = ["baseline", "off", "basic", "detailed"]
    samples = {mode: [] for mode in modes}
    with origin(args.payload_bytes, args.concurrency, args.accelerated) as server:
        for repeat in range(args.repeats):
            # Rotate the order to spread first-run effects across the variants.
            offset = repeat % len(modes)
            for mode in modes[offset:] + modes[:offset]:
                binary = binaries["baseline" if mode == "baseline" else "candidate"]
                samples[mode].append(measure(binary, mode, server, args))
    report = {
        "parameters": {name: value for name, value in vars(args).items() if name not in binaries},
        "binaries": metadata,
        "runs": samples,
        "medians": {
            mode: {metric: median(sample[metric] for sample in runs) for metric in runs[0]}
            for mode, runs in samples.items()
        },
    }
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
