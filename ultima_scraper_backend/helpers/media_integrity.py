"""Tell whether a downloaded video's stored data still matches its own index.

A file can have the right size and still hold wrong bytes, for example after a
drive returned bad data. MP4 stores where every frame is and how long, and
H.264 and HEVC frames are chains of length-prefixed units, so damage breaks
the chain. Walking it reads the file once and decodes nothing. Damage that only
garbles picture data keeps the chain whole and isn't found.
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

logger = logging.getLogger(__name__)

type FileStatus = Literal["ok", "damaged", "unknown"]

CHECKED_SUFFIXES = frozenset({".mp4", ".m4v", ".mov"})
_CHECK_TIMEOUT_SECONDS = 600.0
# What ffprobe says about a file with no usable index, or data past its end.
_UNREADABLE = ("moov atom not found", "Invalid data found when processing input")
_CUT_OFF = "partial file"


@dataclass(frozen=True)
class FileCheck:
    """A check's result, for the size and modified time the file had."""

    status: FileStatus
    size: int
    mtime_ns: int
    damaged_at_seconds: float | None = None

    def holds_for(self, path: Path) -> bool:
        """Whether the file is unchanged since the check."""
        try:
            stat = path.stat()
        except OSError:
            return False
        return (stat.st_size, stat.st_mtime_ns) == (self.size, self.mtime_ns)


def is_checkable(path: Path) -> bool:
    return path.suffix.lower() in CHECKED_SUFFIXES


def _probe(path: Path) -> tuple[dict[str, str], str]:
    """The first video stream's fields, and what ffprobe complained about."""
    result = subprocess.run(
        [
            "ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries",
            "stream=codec_name,codec_tag_string,is_avc,nal_length_size", "-of", "json", str(path),
        ],
        capture_output=True, text=True, errors="replace", check=False,
        timeout=_CHECK_TIMEOUT_SECONDS,
    )
    try:
        streams = json.loads(result.stdout or "{}").get("streams") or [{}]
    except ValueError:
        streams = [{}]
    return dict(streams[0]), result.stderr


def _length_size(stream: dict[str, str]) -> int | None:
    """Bytes in each unit's length prefix, or None when units have no such prefix."""
    if stream.get("codec_name") == "h264" and str(stream.get("is_avc")).lower() == "true":
        try:
            return int(stream.get("nal_length_size") or 0) or None
        except ValueError:
            return None
    if stream.get("codec_name") == "hevc" and stream.get("codec_tag_string") in {"hvc1", "hev1"}:
        return 4
    return None


def _ends_inside_a_box(path: Path, size: int) -> bool:
    """Whether an MP4 stops before the end one of its top-level boxes gives."""
    position = 0
    with path.open("rb") as file:
        while position < size:
            file.seek(position)
            header = file.read(16)
            if position == 0 and header[4:8] != b"ftyp":
                return False
            length = int.from_bytes(header[:4])
            if length == 0:
                return False  # Runs to the end of the file, whatever that is.
            if length == 1:
                length = int.from_bytes(header[8:16])
            if length < 8 or position + length > size:
                return True
            position += length
    return False


def _units_add_up(descriptor: int, position: int, size: int, length_size: int) -> bool:
    end = position + size
    while end - position >= length_size:
        prefix = os.pread(descriptor, length_size, position)
        if len(prefix) < length_size:
            return False
        length = int.from_bytes(prefix)
        position += length_size + length
        if length == 0 or position > end:
            return False
    return True


def _first_damage(path: Path, length_size: int, size: int) -> tuple[bool, float | None, int]:
    """Whether a frame is broken, when it plays, and how many came before it."""
    with (
        tempfile.TemporaryFile("w+", errors="replace") as errors,
        subprocess.Popen(
            [
                "ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries",
                "packet=pts_time,size,pos", "-of", "csv=p=0", str(path),
            ],
            stdout=subprocess.PIPE, stderr=errors, text=True,
        ) as process,
    ):
        assert process.stdout is not None
        descriptor = os.open(path, os.O_RDONLY)
        sound = 0
        last: float | None = 0.0
        try:
            for line in process.stdout:
                fields = line.strip().split(",")
                try:
                    packet_size, position = int(fields[1]), int(fields[2])
                except (IndexError, ValueError):
                    continue
                try:
                    last = float(fields[0])
                except ValueError:
                    last = None
                if position + packet_size > size or not _units_add_up(
                    descriptor, position, packet_size, length_size
                ):
                    process.kill()
                    return True, last, sound
                sound += 1
            process.wait(timeout=_CHECK_TIMEOUT_SECONDS)
        finally:
            os.close(descriptor)
            process.kill()
        errors.seek(0)
        return _CUT_OFF in errors.read(), last, sound


def check_video(path: Path) -> FileCheck | None:
    """Check a video file; None when it can't be read at all.

    ``unknown`` covers formats this can't judge and a missing ffprobe: only
    evidence of broken data makes a file ``damaged``.
    """
    try:
        before = path.stat()
    except OSError:
        return None

    def result(status: FileStatus, damaged_at: float | None = None) -> FileCheck:
        return FileCheck(status, before.st_size, before.st_mtime_ns, damaged_at)

    if not is_checkable(path):
        return result("unknown")
    try:
        stream, complaint = _probe(path)
        length_size = _length_size(stream)
        if length_size is None:
            unreadable = not stream and any(text in complaint for text in _UNREADABLE)
            if unreadable or _ends_inside_a_box(path, before.st_size):
                found = result("damaged", 0.0)
            else:
                found = result("unknown")
        else:
            broken, damaged_at, sound = _first_damage(path, length_size, before.st_size)
            if broken and not sound and stream.get("codec_name") == "hevc":
                # ffprobe doesn't report HEVC's prefix size; 4 may be wrong here.
                found = result("unknown")
            else:
                found = result("damaged", damaged_at) if broken else result("ok")
    except (OSError, subprocess.SubprocessError) as exc:
        logger.warning("Could not check %s: %s", path, type(exc).__name__)
        return result("unknown")
    # A file replaced or still being written meanwhile says nothing.
    return found if found.holds_for(path) else result("unknown")
