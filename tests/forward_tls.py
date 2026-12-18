"""Linux loopback TLS integration. Run with uv run --no-project tests/forward_tls.py."""
from contextlib import closing, contextmanager
import http.client
import http.server
import json
import os
import socket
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
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        reply = self.path.encode() + b" " + body
        self.send_response(201)
        self.send_header("Content-Length", str(len(reply)))
        self.end_headers()
        self.wfile.write(reply)

    def do_GET(self):
        start, end = map(int, self.headers["Range"].removeprefix("bytes=").split("-"))
        ranges.append((start, end))
        self.send_response(206)
        self.send_header("Content-Range", f"bytes {start}-{end}/{len(DATA)}")
        self.send_header("Content-Length", str(end - start + 1))
        self.send_header("ETag", '"local-v1"')
        self.end_headers()
        self.wfile.write(DATA[start:end + 1])


def make_cert(directory, name, ca=None):
    issuer = [] if ca is None else ["-CA", ca/"ca.pem", "-CAkey", ca/"ca.key"]
    subprocess.run([
        "openssl", "req", "-x509", *issuer, "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
        "-nodes", "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
        "-addext", "basicConstraints=critical,CA:FALSE", "-keyout", name+".key", "-out", name+".pem",
    ], check=True, cwd=directory)


@contextmanager
def tls_server(directory, name, address=("127.0.0.1", 0)):
    class Server(http.server.ThreadingHTTPServer):
        address_family = socket.AF_INET6 if ":" in address[0] else socket.AF_INET

        def get_request(self):
            sock, peer = super().get_request()
            sock.settimeout(10)
            return sock, peer

    with Server(address, Source) as server:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(directory/(name+".pem"), directory/(name+".key"))
        server.socket = ctx.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
        thread = threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


def check_tunnel(listen_port, port, origin):
    with closing(http.client.HTTPSConnection(
            "127.0.0.1", listen_port, timeout=10,
            context=ssl.create_default_context(cafile=origin))) as client:
        client.set_tunnel("localhost", port)
        client.connect()
        assert client.sock.getpeercert(binary_form=True) == ssl.PEM_cert_to_DER_cert(origin.read_text())
        client.request("POST", "/tunnel", body=b"probe")
        response = client.getresponse()
        assert response.status == 201 and response.read() == b"/tunnel probe"


def check_filtered_origin(binary, directory):
    ca = directory / "ca"
    make_cert(directory, "local", ca)
    ranges.clear()
    with tls_server(directory, "local") as server:
        port = server.server_port
        bundle = directory / "bundle.pem"
        env = dict(os.environ, SSL_CERT_FILE=str(bundle), SSL_CERT_DIR=str(directory/"empty"))
        # Keep the upstream chain and bundle fixed. Only the signing proxy filters this root.
        for proxy_ca in (directory / "control-ca", ca):
            args = [binary, "forward", "--listen", "127.0.0.1:0",
                    "--ca-dir", proxy_ca, "--ca-port", str(port)]
            with subprocess.Popen(args, cwd=directory, stderr=subprocess.PIPE, text=True, env=env) as proxy:
                try:
                    line = proxy.stderr.readline()
                    assert line.startswith("Listening on http://"), line
                    with closing(http.client.HTTPSConnection(
                            "127.0.0.1", int(line.rsplit(":", 1)[1]), timeout=10,
                            context=ssl.create_default_context(cafile=proxy_ca/"ca.pem"))) as client:
                        client.set_tunnel("localhost", port)
                        client.connect()
                        client.request("GET", "/object", headers={"Host": f"localhost:{port}", "Range": "bytes=0-0"})
                        response = client.getresponse()
                        if proxy_ca == ca:
                            assert response.status == 502, response.status
                            assert not ranges
                        else:
                            assert response.status == 206, response.status
                            assert response.read() == DATA[:1]
                            assert ranges and all(item == (0, 0) for item in ranges), ranges
                            ranges.clear()
                finally:
                    proxy.terminate()


def check_dynamic_ca(binary, directory, port):
    ca = directory / "ca"
    cert, key = ca / "ca.pem", ca / "ca.key"
    args = [binary, "forward", "--listen", "127.0.0.1:0", "--threshold", "1",
            "--segment-size", "256KiB", "--ca-dir", ca, "--ca-port", str(port)]
    subprocess.run([*args, "--check"], cwd=directory, timeout=5, check=True)
    assert not ca.exists()
    ranges.clear()
    # A DNS CONNECT outside the selected port must preserve the origin certificate.
    other_port = 443 if port != 443 else 8443
    with subprocess.Popen([*args[:-1], str(other_port)], cwd=directory,
                          stderr=subprocess.PIPE, text=True) as proxy:
        try:
            line = proxy.stderr.readline()
            assert line.startswith("Listening on http://"), line
            check_tunnel(int(line.rsplit(":", 1)[1]), port, directory/"origin.pem")
        finally:
            proxy.terminate()

    for trusted in (False, True):
        bundle = directory / "proxy.pem"
        if trusted:
            bundle = directory / "bundle.pem"
            bundle.write_bytes(cert.read_bytes() + (directory/"origin.pem").read_bytes())
        env = dict(os.environ, SSL_CERT_FILE=str(bundle), SSL_CERT_DIR=str(directory/"empty"))
        with subprocess.Popen(args, cwd=directory, stderr=subprocess.PIPE, text=True, env=env) as proxy:
            try:
                line = proxy.stderr.readline()
                assert line.startswith("Listening on http://"), line
                listen_port = int(line.rsplit(":", 1)[1])

                def tunnel(host="localhost", cafile=cert):
                    context = ssl.create_default_context(cafile=cafile)
                    context.verify_flags |= ssl.VERIFY_X509_STRICT
                    client = http.client.HTTPSConnection(
                        "127.0.0.1", listen_port, timeout=10,
                        context=context)
                    client.set_tunnel(host, port)
                    return closing(client)

                if not trusted:
                    original = cert.read_bytes(), key.read_bytes()
                    assert all(original)
                    with tunnel(cafile=directory/"proxy.pem") as client:
                        try:
                            client.connect()
                        except ssl.SSLCertVerificationError:
                            pass
                        else:
                            raise AssertionError("client accepted an untrusted proxy CA")
                else:
                    assert (cert.read_bytes(), key.read_bytes()) == original
                    with tunnel("second.invalid") as client:
                        client.connect()
                        second_leaf = client.sock.getpeercert(binary_form=True)

                headers = {"Host": f"localhost:{port}"}
                with tunnel() as client:
                    client.connect()
                    if trusted:
                        assert client.sock.getpeercert(binary_form=True) != second_leaf
                    client.request("GET", "/object", headers=headers)
                    response = client.getresponse()
                    if not trusted:
                        assert response.status == 502, response.status
                        assert not ranges
                        continue
                    assert response.status == 200, response.status
                    assert response.read() == DATA
                    assert sorted(ranges) == [(0, 0)] + [
                        (i, i+262143) for i in range(0, len(DATA), 262144)]

                with tunnel() as client:
                    client.request("POST", "/echo?q=1", body=b"ordinary body", headers=headers)
                    response = client.getresponse()
                    assert response.status == 201, response.status
                    assert response.read() == b"/echo?q=1 ordinary body"
            finally:
                proxy.terminate()


def run(directory):
    (directory/"empty").mkdir()
    binary = Path(os.environ.get("BKMSD_BINARY", "target/release/bkmsd")).resolve()
    make_cert(directory, "proxy")
    make_cert(directory, "origin")
    with tls_server(directory, "origin") as server:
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
        check_dynamic_ca(binary, directory, port)
    check_filtered_origin(binary, directory)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        run(Path(tmp))
    print("Static and dynamic TLS trust, range delivery and POST forwarding passed")
