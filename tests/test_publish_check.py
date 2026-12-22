"""The publish check must accept clean screenshots and reject hidden image data."""
import importlib.util
import struct
import zlib
from pathlib import Path

import pytest

PATH = Path(__file__).resolve().parents[1] / "scripts/check_publish.py"
spec = importlib.util.spec_from_file_location("check_publish", PATH)
check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check)


def png(*extra):
    chunks = [(b"IHDR", b"\0" * 13), *extra, (b"IDAT", b"\0"), (b"IEND", b"")]
    return b"\x89PNG\r\n\x1a\n" + b"".join(
        struct.pack(">I", len(b)) + k + b + struct.pack(">I", zlib.crc32(k + b)) for k, b in chunks)


def test_png_with_capture_time_is_accepted():
    check.inspect(png((b"tEXt", b"date:create\0" + b"2026-12-22")), "a.png")


@pytest.mark.parametrize("data", [
    png((b"eXIf", b"camera")), png((b"tEXt", b"Author\0name")), png((b"iTXt", b"XML:com.adobe.xmp")),
    png() + b"hidden", png()[:-6], b"not a png",
])
def test_png_with_hidden_data_is_rejected(data):
    with pytest.raises(ValueError):
        check.inspect(data, "a.png")
