"""Check trusted local release executables without running them."""
from pathlib import Path
import struct


def _macos(data, cpu):
    magic, machine, _, kind, count, size = struct.unpack_from("<6I", data)
    if (magic, machine, kind) != (0xFEEDFACF, cpu, 2) or 32 + size > len(data):
        return False
    pos = 32
    for _ in range(count):
        cmd, length = struct.unpack_from("<II", data, pos)
        if length < 8 or pos + length > 32 + size:
            return False
        if cmd == 0x32:  # LC_BUILD_VERSION, PLATFORM_MACOS
            return length >= 24 and struct.unpack_from("<I", data, pos + 8)[0] == 1
        if cmd == 0x24:  # LC_VERSION_MIN_MACOSX
            return length >= 16
        pos += length
    return False


def _linux(data, cpu, loader, static):
    kind, machine, _, _, table = struct.unpack_from("<HHIQQ", data, 16)
    stride, count = struct.unpack_from("<HH", data, 54)
    if (data[:7] != b"\x7fELF\x02\x01\x01" or data[7] not in (0, 3)
            or kind not in (2, 3) or machine != cpu or stride != 56):
        return False
    interp = None
    loadable = False
    for i in range(count):
        tag, _, offset, _, _, size, _, _ = struct.unpack_from("<II6Q", data, table + stride * i)
        if offset + size > len(data):
            return False
        if tag == 1:  # PT_LOAD
            loadable = True
        elif tag == 3:  # PT_INTERP
            if static or interp is not None:
                return False
            interp = data[offset:offset + size]
        elif tag == 2 and static:  # Static PIE can have PT_DYNAMIC.
            for entry, _ in struct.iter_unpack("<QQ", data[offset:offset + size]):
                if entry == 0:  # DT_NULL
                    break
                if entry == 1:  # DT_NEEDED
                    return False
    return loadable and (static or interp == loader)


def verify_binary(path: Path, target: str) -> None:
    arch, _, system = target.partition("-")
    if arch not in ("x86_64", "aarch64"):
        raise ValueError(f"unsupported target: {target}")
    arm = arch == "aarch64"
    try:
        data = path.read_bytes()
        if system == "pc-windows-msvc":
            pos, = struct.unpack_from("<I", data, 60)
            signature, cpu, flags, magic = struct.unpack_from("<4sH16xHH", data, pos)
            valid = (data[:2] == b"MZ" and signature == b"PE\0\0" and magic == 0x20B
                     and cpu == (0xAA64 if arm else 0x8664) and flags & 0x2002 == 2)
        elif system == "apple-darwin":
            valid = _macos(data, 0x100000C if arm else 0x1000007)
        elif system in ("unknown-linux-gnu", "unknown-linux-musl"):
            loader = b"/lib/ld-linux-aarch64.so.1\0" if arm else b"/lib64/ld-linux-x86-64.so.2\0"
            valid = _linux(data, 183 if arm else 62, loader, system.endswith("-musl"))
        else:
            raise ValueError(f"unsupported target: {target}")
    except (OSError, struct.error, OverflowError) as exc:
        raise ValueError(f"cannot verify {path} for {target}: {exc}") from exc
    if not valid:
        raise ValueError(f"{path} does not match target {target}")
