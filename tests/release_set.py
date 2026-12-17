"""Offline release-set tests using tiny stand-in archives."""

import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


class ReleaseSet(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.directory = root / "dist"
        self.directory.mkdir()
        self.summary = self.directory / "SHA256SUMS"
        self.summary.write_bytes(b"stale")
        self.script = root / "packaging/release_set.py"
        self.script.parent.mkdir()
        packaging = Path(__file__).resolve().parents[1] / "packaging"
        shutil.copyfile(packaging / "release_set.py", self.script)
        (root / "Cargo.toml").write_text('[workspace.package]\nversion = "9.8.7"\n')
        self.config = self.script.with_name("targets.json")
        self.targets = json.loads((packaging / "targets.json").read_text())
        self.lines = []
        for item in sorted(self.targets, key=lambda item: item["target"]):
            target = item["target"]
            ext = "zip" if "-windows-" in target else "tar.gz"
            self.archive = self.directory / f"bkmsd-9.8.7-{target}.{ext}"
            data = target.encode()
            self.archive.write_bytes(data)
            line = f"{hashlib.sha256(data).hexdigest()}  {self.archive.name}\n".encode()
            self.checksum = self.directory / (self.archive.name + ".sha256")
            self.checksum.write_bytes(line)
            self.lines.append(line)
        self.config.write_text(json.dumps(self.targets))

    def check(self, valid=False):
        result = subprocess.run([sys.executable, self.script, self.directory], capture_output=True)
        self.assertEqual(result.returncode, 0 if valid else 2, result.stderr)
        if valid:
            self.assertEqual(self.summary.read_bytes(), b"".join(self.lines))
        else:
            self.assertFalse(self.summary.exists())

    def test_complete(self):
        self.check(True)

    def test_duplicate(self):
        self.targets[-1] = self.targets[0]
        self.config.write_text(json.dumps(self.targets))
        self.check()

    def test_wrong_version(self):
        (self.script.parents[1] / "Cargo.toml").write_text('[workspace.package]\nversion = "9.8.8"\n')
        self.check()

    def test_missing(self):
        self.checksum.unlink()
        self.check()

    def test_tampered(self):
        self.archive.write_bytes(b"changed")
        self.check()

    def test_format(self):
        self.checksum.write_bytes(self.lines[-1].replace(b"  ", b" "))
        self.check()

    def test_extra(self):
        (self.directory / "unexpected").touch()
        self.check()


if __name__ == "__main__":
    unittest.main()
