"""Linux loopback TLS integration. Run with uv run --no-project tests/forward_tls.py."""
import http.client
import http.server
import json
import os
import ssl
import subprocess
import tempfile
import threading
from pathlib import Path

if not __debug__:
    raise RuntimeError("TLS validation requires Python assertions")

DATA = b"".join(i.to_bytes(4, "big") for i in range(262144))
ranges = []


class Source(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        start, end = map(int, self.headers["Range"].removeprefix("bytes=").split("-"))
        ranges.append((start, end))
        self.send_response(206)
        self.send_header("Content-Range", f"bytes {start}-{end}/{len(DATA)}")
        self.send_header("Content-Length", str(end - start + 1))
        self.send_header("ETag", '"local-v1"')
        self.end_headers()
        self.wfile.write(DATA[start:end + 1])


def run(directory):
    binary = Path(os.environ.get("BKMSD_BINARY", "target/release/bkmsd")).resolve()
    for name in ("proxy", "origin"):
        subprocess.run([
            "openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
            "-nodes", "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
            "-addext", "basicConstraints=critical,CA:FALSE", "-keyout", name+".key", "-out", name+".pem",
        ], check=True, cwd=directory)
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Source) as server:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(directory/"origin.pem", directory/"origin.key")
        server.socket = ctx.wrap_socket(server.socket, server_side=True)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        port = server.server_port
        args = [binary, "forward", "--listen", "127.0.0.1:0", "--threshold", "1",
                "--segment-size", "256KiB", "--tls-origin", f"localhost:{port}",
                "--tls-cert", "proxy.pem", "--tls-key", "proxy.key"]
        config = directory / "forward.toml"
        config.write_text(f"""[download]
threshold = 1
segment_size = "256KiB"
[forward]
listen = "127.0.0.1:0"
tls_origin = "localhost:{port}"
tls_cert = "proxy.pem"
tls_key = "proxy.key"
""")
        configured = [binary, "--config", config, "forward"]
        # Use a different working directory to test config-relative paths.
        def check(*extra):
            return subprocess.run([*configured, "--check", *extra], cwd=directory.parent,
                                  timeout=5, capture_output=True, text=True)

        result = check()
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout) == {
            "listen": "127.0.0.1:0", "stats_secs": 0, "tls_origin": f"localhost:{port}"
        }
        assert check("--tls-key", directory/"proxy.key").returncode != 0
        mismatch = check("--tls-origin", f"localhost:{port}", "--tls-cert",
                         directory/"proxy.pem", "--tls-key", directory/"origin.key")
        assert mismatch.returncode != 0 and not mismatch.stdout
        assert not ranges
        for trusted in (False, True):
            env = dict(os.environ, SSL_CERT_FILE=str(directory/("origin.pem" if trusted else "proxy.pem")))
            with subprocess.Popen(configured if trusted else args, cwd=directory, stderr=subprocess.PIPE, text=True, env=env) as proxy:
                try:
                    line = proxy.stderr.readline()
                    assert line.startswith("Listening on http://"), line
                    client = http.client.HTTPSConnection("127.0.0.1", int(line.rsplit(":", 1)[1]),
                        timeout=10, context=ssl.create_default_context(cafile=directory/"proxy.pem"))
                    client.set_tunnel("localhost", port)
                    client.request("GET", "/object", headers={"Host": f"localhost:{port}"})
                    response = client.getresponse()
                    assert response.status == (200 if trusted else 502), response.status
                    if trusted:
                        assert response.read() == DATA
                        assert sorted(ranges) == [(0, 0)] + [(i, i+262143) for i in range(0, len(DATA), 262144)]
                    else:
                        assert not ranges
                    client.close()
                finally:
                    proxy.terminate()
        server.shutdown()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        run(Path(tmp))
    print("TLS trust rejection and exact range delivery passed")
