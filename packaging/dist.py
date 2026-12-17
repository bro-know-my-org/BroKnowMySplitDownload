"""Bundle a native release build. Requires Python 3.11+ and the Rust toolchain."""
import argparse
import gzip
import hashlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import zipfile

from verify_binary import verify_binary

ROOT = Path(__file__).resolve().parents[1]
# Explicit list: never distribute local configuration, certificates or logs.
SERVICES = {
    "linux": ("systemd", "bkmsd.service", "bkmsd-forward.service", "bkmsd-service"),
    "darwin": ("launchd", "generate.py"),
    "win32": ("windows", "bkmsd-task.ps1"),
}


def manifest(binary):
    yield binary.name, binary, 0o755
    yield "bkmsd.example.toml", ROOT / "bkmsd.example.toml", 0o644
    yield "INSTALL.md", ROOT / "packaging/INSTALL.md", 0o644
    for license_name in ("LICENSE-MIT", "LICENSE-APACHE"):
        yield license_name, ROOT / license_name, 0o644
    folder, *files = SERVICES[sys.platform]
    for name in ["README.md", *files]:
        path = Path("packaging", folder, name)
        yield path.as_posix(), ROOT / path, 0o755 if name == "bkmsd-service" else 0o644


def bundle(archive, stem, binary):
    # Normalize ownership, timestamps and modes independently of the checkout.
    if sys.platform == "win32":
        with zipfile.ZipFile(archive, "w") as out:
            for name, source, mode in manifest(binary):
                entry = zipfile.ZipInfo(f"{stem}/{name}")
                entry.create_system = 3
                entry.external_attr = (0o100000 | mode) << 16
                out.writestr(entry, source.read_bytes(), compress_type=zipfile.ZIP_DEFLATED)
    else:
        with gzip.GzipFile(archive, "wb", mtime=0) as stream, \
             tarfile.open(fileobj=stream, mode="w|") as out:
            for name, source, mode in manifest(binary):
                data = source.read_bytes()
                entry = tarfile.TarInfo(f"{stem}/{name}")
                entry.size = len(data)
                entry.mode = mode
                out.addfile(entry, io.BytesIO(data))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=ROOT / "target/dist")
    targets = json.loads((ROOT / "packaging/targets.json").read_text(encoding="utf-8"))
    parser.add_argument("--target", choices=[item["target"] for item in targets],
                        help="Rust target built with cargo --target, executable on this machine")
    parser.add_argument("--release-dir", type=Path)
    args = parser.parse_args()
    if sys.platform not in SERVICES:
        parser.error("unsupported host platform")
    if args.target:
        target = args.target
        default_dir = ROOT / "target" / target / "release"
    else:
        rustc = subprocess.check_output(["rustc", "-vV"], text=True, timeout=15)
        target = next(line[6:] for line in rustc.splitlines() if line.startswith("host: "))
        default_dir = ROOT / "target/release"
    platform = {"win32": "-windows-", "linux": "-linux-", "darwin": "-apple-"}[sys.platform]
    if platform not in target:
        parser.error("target OS must match the packaging runner")
    binary = (args.release_dir or default_dir).resolve() / ("bkmsd.exe" if sys.platform == "win32" else "bkmsd")
    try:
        verify_binary(binary, target)
    except ValueError as error:
        parser.error(str(error))
    version = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]["package"]["version"]
    actual = subprocess.check_output([binary, "--version"], text=True, timeout=10).strip()
    if actual != f"bkmsd {version}":
        parser.error(f"unexpected binary version: {actual}")
    stem = f"bkmsd-{version}-{target}"
    name = stem + (".zip" if sys.platform == "win32" else ".tar.gz")
    args.out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=args.out) as staging:
        archive = Path(staging) / name
        bundle(archive, stem, binary)
        with archive.open("rb") as file:
            digest = hashlib.file_digest(file, "sha256").hexdigest()
        checksum = archive.with_name(name + ".sha256")
        checksum.write_text(f"{digest}  {name}\n", encoding="ascii", newline="\n")
        for item in [archive, checksum]:
            print(item.replace(args.out / item.name))


if __name__ == "__main__":
    main()
