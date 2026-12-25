"""Tests for how ``FileLike.read_text`` detects the encoding."""

import codecs
from pathlib import Path

import pytest

from cocoindex.connectors import localfs


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("bom", "encoding"),
    [
        (codecs.BOM_UTF8, "utf-8"),
        (codecs.BOM_UTF16_LE, "utf-16-le"),
        (codecs.BOM_UTF16_BE, "utf-16-be"),
        (codecs.BOM_UTF32_LE, "utf-32-le"),
        (codecs.BOM_UTF32_BE, "utf-32-be"),
        (b"", "utf-8"),
    ],
)
async def test_read_text_drops_the_bom(
    tmp_path: Path, bom: bytes, encoding: str
) -> None:
    text = "# Größe 📏\n"
    (tmp_path / "doc.md").write_bytes(bom + text.encode(encoding))

    files = [file async for file in localfs.walk_dir(tmp_path)]

    assert [await file.read_text() for file in files] == [text]
