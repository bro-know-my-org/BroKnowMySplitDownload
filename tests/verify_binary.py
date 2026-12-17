"""Offline checks with synthetic 64-bit executable headers."""
from pathlib import Path
import struct
import runpy
import tempfile
import unittest

module = Path(__file__).resolve().parents[1] / "packaging" / "verify_binary.py"
verify_binary = runpy.run_path(str(module))["verify_binary"]


def elf(cpu, tag, payload):
    header = bytearray(64)
    header[:7] = b"\x7fELF\x02\x01\x01"
    struct.pack_into("<HHIQQ", header, 16, 3, cpu, 1, 0, 64)
    struct.pack_into("<HHH", header, 52, 64, 56, 2)
    load = struct.pack("<II6Q", 1, 5, 0, 0, 0, 176, 176, 8)
    segment = struct.pack("<II6Q", tag, 4, 176, 0, 0, len(payload), len(payload), 8)
    return header + load + segment + payload


class VerifyBinary(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "bkmsd"

    def test_targets(self):
        for arm, arch in enumerate(("x86_64", "aarch64")):
            other = "x86_64" if arm else "aarch64"
            cpu = 183 if arm else 62
            loader = b"/lib/ld-linux-aarch64.so.1\0" if arm else b"/lib64/ld-linux-x86-64.so.2\0"
            pe = struct.pack("<2s58xI4sH16xHH", b"MZ", 64, b"PE\0\0", 0xAA64 if arm else 0x8664, 2, 0x20B)
            mac = struct.pack("<8I6I", 0xFEEDFACF, 0x100000C if arm else 0x1000007,
                              0, 2, 1, 24, 0, 0, 0x32, 24, 1, 0, 0, 0)
            for system, data in [
                ("pc-windows-msvc", pe), ("apple-darwin", mac),
                ("unknown-linux-gnu", elf(cpu, 3, loader)),
                ("unknown-linux-musl", elf(cpu, 2, bytes(16))),
            ]:
                with self.subTest(arch=arch, system=system):
                    self.path.write_bytes(data)
                    verify_binary(self.path, f"{arch}-{system}")
                    with self.assertRaises(ValueError):
                        verify_binary(self.path, f"{other}-{system}")

    def test_bad_linkage(self):
        for data in (elf(62, 3, b"/lib/ld-musl-x86_64.so.1\0"),
                     elf(62, 2, struct.pack("<QQ", 1, 42) + bytes(16)), b"truncated"):
            self.path.write_bytes(data)
            for abi in ("gnu", "musl"):
                with self.assertRaises(ValueError):
                    verify_binary(self.path, f"x86_64-unknown-linux-{abi}")


if __name__ == "__main__":
    unittest.main()
