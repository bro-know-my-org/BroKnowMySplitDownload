"""Verify the complete bkmsd release and write SHA256SUMS."""

import argparse
import hashlib
import json
from pathlib import Path
import tomllib

ROOT = Path(__file__).resolve().parents[1]
SUFFIXES = ("pc-windows-msvc", "unknown-linux-gnu", "unknown-linux-musl", "apple-darwin")


def verify(directory):
    summary = directory / "SHA256SUMS"
    summary.unlink(missing_ok=True)
    with (ROOT / "Cargo.toml").open("rb") as manifest:
        version = tomllib.load(manifest)["workspace"]["package"]["version"]
    targets = json.loads((ROOT / "packaging/targets.json").read_text(encoding="utf-8"))
    expected = {
        f"{arch}-{suffix}"
        for arch in ("x86_64", "aarch64")
        for suffix in SUFFIXES
    }
    if not isinstance(targets, list) or len(targets) != len(expected) or {
        item["target"] for item in targets if item["os"]
    } != expected:
        raise ValueError("targets.json must contain each supported target exactly once with a runner")

    archives = {
        f"bkmsd-{version}-{target}" + (".zip" if "-windows-" in target else ".tar.gz")
        for target in expected
    }
    required = archives | {name + ".sha256" for name in archives}
    actual = {entry.name for entry in directory.iterdir()}
    if actual != required:
        raise ValueError(f"missing {sorted(required - actual)}, unexpected {sorted(actual - required)}")
    for name in required:
        path = directory / name
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"expected regular file: {name}")

    lines = []
    for name in sorted(archives):
        with (directory / name).open("rb") as archive:
            digest = hashlib.file_digest(archive, "sha256").hexdigest()
        line = f"{digest}  {name}\n".encode("ascii")
        if (directory / (name + ".sha256")).read_bytes() != line:
            raise ValueError(f"invalid checksum for {name}")
        lines.append(line)
    summary.write_bytes(b"".join(lines))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    try:
        verify(parser.parse_args().directory)
    except (OSError, ValueError, TypeError, KeyError) as error:
        parser.error(str(error))
