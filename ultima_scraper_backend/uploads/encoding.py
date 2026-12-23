"""Re-encode videos before they go up. Originals are only ever read.

Two modes:

- ``fixed``: one quality for every video. Arguments per encoder family follow
  each one's own quality knob: CRF for the software encoders, CQ for NVENC,
  global quality for QSV, QP for VAAPI and AMF.
- ``crf_search``: per video, ab-av1 (github.com/alexheretic/ab-av1) runs a
  ``crf-search`` (an interpolated binary search over short sample encodes)
  for the highest CRF whose samples still reach ``min_vmaf`` (or
  ``min_xpsnr``) within ``max_encoded_percent`` of the source size, then
  ``encode --verify`` at that CRF. A video no CRF satisfies goes up as it
  is; so does one already in AV1. This is the
  desktop ``av1-convert.sh`` flow.

Every encode is checked before it replaces the original in the upload (the
right codec, the full duration, every audio track, a clean decode at the
end), and one that comes out no smaller than its source is thrown away.
Encodes go to the work dir and are deleted by the caller once uploaded.

ab-av1 runs on a pseudo-terminal so its progress bar can be read; its JSON
results come on stdout. ``USR_AB_AV1_BIN`` names the binary and
``USR_AB_AV1_FFMPEG_DIR`` an ffmpeg with libvmaf to put first on its PATH.
"""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import json
import logging
import os
import pty
import re
import shutil
import signal
import struct
import tempfile
import threading
from contextvars import ContextVar
import termios
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, TypeVar

from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)
T = TypeVar("T")

VIDEO_SUFFIXES = frozenset({".mp4", ".mkv", ".mov", ".webm", ".m4v", ".avi", ".ts", ".wmv", ".flv"})
# Planning guess for an encode's size relative to its source; real sizes
# replace it as files are encoded.
DEFAULT_PREDICTED_RATIO = 0.7
SEARCH_TIMEOUT = 6 * 3600.0
ENCODE_TIMEOUT = 24 * 3600.0

# (fraction done or None, a line describing what is happening or None)
Progress = Callable[[float | None, str | None], None]


class EncodeOptions(BaseModel):
    enabled: bool = False
    mode: Literal["fixed", "crf_search"] = "fixed"
    encoder: str = Field(default="libsvtav1", description="An ffmpeg encoder a chosen backend reported")
    quality: int = Field(default=30, ge=0, le=63, description="fixed: CRF / CQ / QP, lower is better")
    preset: str | None = Field(default=None, description="Encoder preset; its default when unset")
    audio: str = Field(default="copy", description="copy, or an audio codec such as aac or libopus")
    audio_bitrate: str = "160k"
    container: str = Field(default="mp4", pattern=r"^(mp4|mkv)$")
    predicted_ratio: float = Field(default=DEFAULT_PREDICTED_RATIO, gt=0, le=1.5)
    # Leave short clips alone: encoding them saves little.
    min_source_bytes: int = Field(default=8 * 1024**2, ge=0)
    # crf_search
    metric: Literal["vmaf", "xpsnr"] = "vmaf"
    min_vmaf: float = Field(default=95.0, ge=0, le=100)
    min_xpsnr: float = Field(default=40.0, ge=0, le=100)
    max_encoded_percent: float = Field(default=80.0, gt=0, le=100)
    samples: int | None = Field(default=None, ge=1, le=50, description="Sample count; ab-av1 picks when unset")
    sample_duration: str | None = Field(default=None, pattern=r"^\d+(\.\d+)?s$", description="e.g. 20s")

    def planning_ratio(self) -> float:
        """Size of an encode relative to its source, for packing parts.

        A CRF search never keeps an encode above ``max_encoded_percent``,
        so that is a safe upper bound."""
        if self.mode == "crf_search":
            return self.max_encoded_percent / 100
        return self.predicted_ratio

    def capabilities(self) -> list[str]:
        """What a backend must offer to run this encode."""
        if not self.enabled:
            return []
        if self.mode == "crf_search":
            return [f"crf-search:{self.metric}", f"encoder:{self.encoder}"]
        return [f"encoder:{self.encoder}"]


def is_video(path: Path) -> bool:
    return path.suffix.lower() in VIDEO_SUFFIXES


def encoder_family(encoder: str) -> str:
    for family in ("nvenc", "qsv", "vaapi", "amf", "vulkan"):
        if encoder.endswith(f"_{family}"):
            return family
    return "software"


def is_gpu_encoder(encoder: str) -> bool:
    return encoder_family(encoder) != "software"


def build_command(
    options: EncodeOptions,
    source: Path,
    output: Path,
    *,
    ffmpeg: str = "ffmpeg",
    gpu_index: int | None = None,
    render_node: str | None = None,
    gpu_decode: bool = True,
) -> list[str]:
    encoder = options.encoder
    family = encoder_family(encoder)
    command = [ffmpeg, "-hide_banner", "-nostdin", "-y"]
    if family == "vaapi":
        command += ["-vaapi_device", render_node or "/dev/dri/renderD128"]
    if family == "nvenc" and gpu_decode:
        command += ["-hwaccel", "cuda", "-hwaccel_output_format", "cuda"]
        if gpu_index is not None:
            command += ["-hwaccel_device", str(gpu_index)]
    command += ["-i", str(source), "-map", "0:v:0", "-map", "0:a?", "-c:v", encoder]
    quality = str(options.quality)
    if family == "nvenc":
        command += ["-rc", "vbr", "-cq", quality, "-b:v", "0"]
        if gpu_index is not None:
            command += ["-gpu", str(gpu_index)]
        command += ["-preset", options.preset or "p5"]
    elif family == "qsv":
        command += ["-global_quality", quality, "-preset", options.preset or "medium"]
    elif family == "vaapi":
        command += ["-vf", "format=nv12,hwupload", "-qp", quality]
    elif family == "amf":
        command += ["-rc", "cqp", "-qp_i", quality, "-qp_p", quality]
    elif family == "vulkan":
        command += ["-vf", "format=nv12,hwupload", "-qp", quality]
    elif encoder == "libsvtav1":
        command += ["-crf", quality, "-preset", options.preset or "8", "-pix_fmt", "yuv420p10le"]
    elif encoder == "libaom-av1":
        command += ["-crf", quality, "-b:v", "0", "-cpu-used", options.preset or "6"]
    elif encoder in {"libx264", "libx265"}:
        command += ["-crf", quality, "-preset", options.preset or "medium"]
    elif encoder == "libvpx-vp9":
        command += ["-crf", quality, "-b:v", "0", "-row-mt", "1"]
    else:
        command += ["-crf", quality]
        if options.preset:
            command += ["-preset", options.preset]
    command += ["-c:a", options.audio]
    if options.audio != "copy":
        command += ["-b:a", options.audio_bitrate]
    if options.container == "mp4":
        command += ["-movflags", "+faststart"]
    command += ["-progress", "pipe:2", "-nostats", str(output)]
    return command


def progress_seconds(line: str) -> float | None:
    if line.startswith("out_time_us=") or line.startswith("out_time_ms="):
        try:
            return float(line.partition("=")[2]) / 1_000_000
        except ValueError:
            return None
    if not line.startswith("out_time="):
        return None
    match = re.fullmatch(r"(\d+):(\d+):(\d+(?:\.\d+)?)", line.partition("=")[2].strip())
    if not match:
        return None
    hours, minutes, seconds = match.groups()
    return int(hours) * 3600 + int(minutes) * 60 + float(seconds)


async def probe_duration(path: Path, ffprobe: str = "ffprobe") -> float | None:
    process = await asyncio.create_subprocess_exec(
        ffprobe, "-v", "error", "-show_entries", "format=duration",
        "-of", "default=noprint_wrappers=1:nokey=1", str(path),
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
    )
    stdout, _ = await process.communicate()
    try:
        return float(stdout.decode().strip())
    except ValueError:
        return None


# Where encodes go: RAM first, a disk folder when RAM lacks the room. As in
# av1-convert.sh, RAM is used only with room for the worst-case encode plus
# headroom; encodes running at once in this process reserve their share.
RAM_HEADROOM = 2 * 1024**3
DEFAULT_RAM_DIR = "/dev/shm/usr-upload-encodes"
_reservations_lock = threading.Lock()
_reserved: dict[str, int] = {}
_held: dict[str, WorkReservation] = {}
_current_dir: ContextVar[Path | None] = ContextVar("upload_work_dir", default=None)


@dataclass(slots=True)
class WorkReservation:
    directory: Path
    bytes: int
    in_ram: bool
    released: bool = False

    def release(self) -> None:
        with _reservations_lock:
            if self.released:
                return
            self.released = True
            key = str(self.directory)
            _reserved[key] = max(_reserved.get(key, 0) - self.bytes, 0)


def ram_work_dir() -> Path | None:
    """The RAM folder, or None when there is none. USR_UPLOAD_RAM_DIR="" turns it off."""
    configured = os.environ.get("USR_UPLOAD_RAM_DIR")
    if configured is not None:
        return Path(configured) if configured.strip() else None
    return Path(DEFAULT_RAM_DIR) if Path("/dev/shm").is_dir() else None


def disk_work_dir() -> Path:
    configured = os.environ.get("USR_UPLOAD_WORK_DIR")
    return Path(configured) if configured else Path.home() / ".cache" / "ultima_scraper" / "upload-encodes"


def _free_bytes(path: Path) -> int:
    try:
        return shutil.disk_usage(path).free
    except OSError:
        return 0


def reserve_work_dir(need_bytes: int) -> WorkReservation:
    """A folder for an encode of up to ``need_bytes``: RAM when it has room, else disk."""
    need = max(int(need_bytes), 0)
    ram = ram_work_dir()
    if ram is not None:
        try:
            ram.mkdir(parents=True, exist_ok=True)
        except OSError:
            ram = None
    with _reservations_lock:
        if ram is not None:
            key = str(ram)
            if _free_bytes(ram) - _reserved.get(key, 0) >= need + RAM_HEADROOM:
                _reserved[key] = _reserved.get(key, 0) + need
                return WorkReservation(ram, need, in_ram=True)
        disk = disk_work_dir()
        disk.mkdir(parents=True, exist_ok=True)
        _reserved[str(disk)] = _reserved.get(str(disk), 0) + need
        return WorkReservation(disk, need, in_ram=False)


def work_dir() -> Path:
    """The folder chosen for the encode in progress (the disk folder outside one)."""
    chosen = _current_dir.get()
    if chosen is not None:
        return chosen
    path = disk_work_dir()
    path.mkdir(parents=True, exist_ok=True)
    return path


def discard(path: Path | None) -> None:
    """Delete an uploaded encode and free its room in the work folder."""
    if path is None:
        return
    path.unlink(missing_ok=True)
    with _reservations_lock:
        reservation = _held.pop(str(path), None)
    if reservation is not None:
        reservation.release()


async def encode(
    options: EncodeOptions,
    source: Path,
    *,
    gpu_index: int | None = None,
    on_progress: Callable[[float], None] | None = None,
    gpu_decode: bool = True,
) -> Path | None:
    """Encode ``source`` into the work dir. None when the encode is not smaller.

    The caller deletes the returned file once it is uploaded.
    """
    suffix = f".{options.container}"
    output = work_dir() / f"{source.stem}.{os.getpid()}.{id(source):x}{suffix}"
    duration = await probe_duration(source)
    process = await asyncio.create_subprocess_exec(
        *build_command(options, source, output, gpu_index=gpu_index, gpu_decode=gpu_decode),
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    assert process.stderr is not None
    tail: list[str] = []
    try:
        async for raw in process.stderr:
            line = raw.decode(errors="replace").strip()
            seconds = progress_seconds(line)
            if seconds is not None:
                if on_progress is not None and duration:
                    on_progress(min(1.0, seconds / duration))
            elif line and not line.startswith(("frame=", "fps=", "stream_", "bitrate=", "total_size=", "speed=", "progress=", "dup_frames=", "drop_frames=")):
                tail = [*tail[-9:], line]
        code = await process.wait()
    except asyncio.CancelledError:
        process.kill()
        await process.wait()
        output.unlink(missing_ok=True)
        raise
    if code != 0 or not output.is_file():
        output.unlink(missing_ok=True)
        raise RuntimeError(f"ffmpeg {options.encoder} failed ({code}): {' | '.join(tail)[-500:]}")
    if output.stat().st_size >= source.stat().st_size:
        output.unlink(missing_ok=True)
        return None
    return output


# ----------------------------------------------------------------- probing


async def _capture(*argv: str, timeout: float = 120.0) -> tuple[int, str]:
    process = await asyncio.create_subprocess_exec(
        *argv, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL
    )
    try:
        stdout, _ = await asyncio.wait_for(process.communicate(), timeout=timeout)
    except (TimeoutError, asyncio.CancelledError):
        process.kill()
        await process.wait()
        raise
    return process.returncode or 0, stdout.decode(errors="replace")


async def _probe(path: Path, *args: str) -> list[str]:
    code, out = await _capture("ffprobe", "-v", "error", *args, "-of", "default=nw=1:nk=1", str(path))
    return [line.strip() for line in out.splitlines() if line.strip()] if code == 0 else []


async def video_codec(path: Path) -> str | None:
    found = await _probe(path, "-select_streams", "v:0", "-show_entries", "stream=codec_name")
    return found[0] if found else None


async def _video_span(path: Path) -> float:
    """Seconds between the first and last video packet (demux only)."""
    code, out = await _capture(
        "ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries", "packet=pts_time",
        "-of", "csv=p=0", str(path), timeout=1800,
    )
    stamps = []
    for line in out.splitlines():
        try:
            stamps.append(float(line.split(",")[0]))
        except ValueError:
            continue
    return max(stamps) - min(stamps) if code == 0 and stamps else 0.0


def expected_codec(encoder: str) -> str | None:
    name = encoder.lower()
    if "av1" in name:
        return "av1"
    if "265" in name or "hevc" in name:
        return "hevc"
    if "264" in name:
        return "h264"
    if "vp9" in name:
        return "vp9"
    return None


async def verify_encode(source: Path, output: Path, encoder: str) -> str | None:
    """Why ``output`` is not a faithful encode of ``source``, or None.

    The checks of av1-convert.sh: the codec asked for, the same duration
    (within 0.5%, at least 1 s), the video really runs that long (a header
    can claim the full length of a cut-short file), every audio track kept,
    and the last seconds decode cleanly."""
    codec = await video_codec(output)
    wanted = expected_codec(encoder)
    if wanted and codec != wanted:
        return f"output video is {codec or 'unreadable'}, not {wanted}"
    source_d = await _probe(source, "-show_entries", "format=duration")
    output_d = await _probe(output, "-show_entries", "format=duration")
    try:
        a, b = float(source_d[0]), float(output_d[0])
    except (IndexError, ValueError):
        return "could not read the durations"
    if abs(a - b) > max(1.0, a * 0.005):
        return f"duration differs ({a:.1f}s source, {b:.1f}s encode)"
    source_span, output_span = await _video_span(source), await _video_span(output)
    if source_span > 0 and output_span < source_span - 0.2:
        return f"encode is incomplete ({output_span:.1f}s of video, source has {source_span:.1f}s)"
    source_audio = await _probe(source, "-select_streams", "a", "-show_entries", "stream=index")
    output_audio = await _probe(output, "-select_streams", "a", "-show_entries", "stream=index")
    if len(output_audio) < len(source_audio):
        return f"encode has {len(output_audio)} audio track(s), source has {len(source_audio)}"
    code, _ = await _capture(
        "ffmpeg", "-v", "error", "-xerror", "-sseof", "-5", "-i", str(output), "-map", "0:v:0", "-f", "null", "-"
    )
    if code != 0:
        return "the end of the encode does not decode cleanly"
    return None


# ------------------------------------------------------------------- ab-av1


def ab_av1_binary() -> str | None:
    explicit = os.environ.get("USR_AB_AV1_BIN")
    if explicit:
        return explicit if Path(explicit).is_file() else None
    return shutil.which("ab-av1")


def ab_av1_env() -> dict[str, str]:
    env = dict(os.environ)
    ffmpeg_dir = os.environ.get("USR_AB_AV1_FFMPEG_DIR")
    if ffmpeg_dir:
        env["PATH"] = f"{ffmpeg_dir}{os.pathsep}{env.get('PATH', '')}"
    # A real terminal type makes ab-av1 draw its progress bar.
    env.setdefault("TERM", "xterm-256color")
    env["TERM"] = env["TERM"] if env["TERM"] not in {"", "dumb"} else "xterm-256color"
    env.setdefault("RUST_LOG", "info")
    return env


_ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]|\x1b\][^\x07]*\x07")
# "00:00:05 crf 37.5 2/2 #####----- (enc 63 fps, eta 38s)" while searching,
# "00:00:03 #####----- (53 fps, eta 34s)" while encoding.
_BAR = re.compile(
    r"(\d+:\d\d:\d\d)\s+(?:crf ([\d.]+) (\d+)/(\d+)\s+)?([#\-]{5,})\s+\(([^)]*)\)"
)
# A CRF the search finished trying: "crf 37.5 VMAF 90.64 (22%)".
_CRF_SCORE = re.compile(r"crf ([\d.]+) (VMAF|XPSNR) ([\d.]+) \((\d+)%\)")
_DURATION = re.compile(r"(\d+)\s*([dhms])")


def parse_eta(text: str) -> float | None:
    found = _DURATION.findall(text)
    if not found:
        return None
    scale = {"d": 86400, "h": 3600, "m": 60, "s": 1}
    return float(sum(int(value) * scale[unit] for value, unit in found))


@dataclass(slots=True)
class Bar:
    fraction: float
    fps: float | None
    eta: float | None
    stage: str | None = None  # enc / vmaf / encoding while searching
    crf: str | None = None
    sample: str | None = None


def parse_bar(line: str) -> Bar | None:
    """An ab-av1 progress bar line."""
    found = _BAR.search(line)
    if not found:
        return None
    crf, index, total, bar, inner = found.group(2, 3, 4, 5, 6)
    fps = re.search(r"([\d.]+) fps", inner)
    eta = re.search(r"eta ([^,)]+)", inner)
    stage = re.match(r"\s*([a-z]+)", inner)
    return Bar(
        fraction=bar.count("#") / len(bar),
        fps=float(fps.group(1)) if fps else None,
        eta=parse_eta(eta.group(1)) if eta else None,
        stage=stage.group(1) if stage and stage.group(1) != "eta" else None,
        crf=crf,
        sample=f"{index}/{total}" if index else None,
    )


async def run_on_pty(
    argv: Sequence[str],
    on_line: Callable[[str], None],
    *,
    env: dict[str, str] | None = None,
    capture_stdout: bool = False,
    timeout: float = ENCODE_TIMEOUT,
) -> tuple[int, str]:
    """Run with stderr (and stdout unless captured) on a pty; lines go to ``on_line``.

    Killed with its whole process group (ab-av1's ffmpeg children too) on
    cancellation or timeout."""
    master, slave = pty.openpty()
    with contextlib.suppress(OSError):
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 50, 200, 0, 0))
    process = await asyncio.create_subprocess_exec(
        *argv,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE if capture_stdout else slave,
        stderr=slave,
        env=env,
        start_new_session=True,
    )
    os.close(slave)
    loop = asyncio.get_running_loop()
    finished = asyncio.Event()
    pending = b""

    def readable() -> None:
        nonlocal pending
        try:
            chunk = os.read(master, 65536)
        except OSError:
            chunk = b""
        if not chunk:
            loop.remove_reader(master)
            finished.set()
            return
        pending += chunk
        *lines, pending = re.split(rb"[\r\n]", pending)
        for raw in lines:
            text = _ANSI.sub("", raw.decode(errors="replace")).strip()
            if text:
                on_line(text)

    loop.add_reader(master, readable)

    async def drain_stdout() -> str:
        if not capture_stdout or process.stdout is None:
            return ""
        return (await process.stdout.read()).decode(errors="replace")

    try:
        stdout, _ = await asyncio.wait_for(
            asyncio.gather(drain_stdout(), process.wait()), timeout=timeout
        )
        await asyncio.wait_for(finished.wait(), timeout=5)
    except (TimeoutError, asyncio.CancelledError):
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        await process.wait()
        raise
    finally:
        with contextlib.suppress(Exception):
            loop.remove_reader(master)
        os.close(master)
    return process.returncode or 0, stdout


@dataclass(slots=True)
class SearchResult:
    crf: float
    score: float
    metric: str
    predicted_percent: float
    predicted_size: int | None
    predicted_seconds: float | None
    attempts: list[dict[str, Any]] = field(default_factory=list)


class CrfSearchFailed(RuntimeError):
    """No CRF reached the target score within the size limit."""


def _common_args(options: EncodeOptions, gpu_index: int | None, gpu_decode: bool = True) -> list[str]:
    args = ["--encoder", options.encoder]
    if options.preset:
        args += ["--preset", options.preset]
    if encoder_family(options.encoder) == "nvenc":
        if gpu_index is not None:
            args += ["--enc", f"gpu={gpu_index}"]
        if gpu_decode:
            # Decode on the same GPU and keep frames there: the CPU then only
            # does the VMAF scoring, which has no GPU build here.
            args += ["--enc-input", "hwaccel=cuda", "--enc-input", "hwaccel_output_format=cuda"]
            if gpu_index is not None:
                args += ["--enc-input", f"hwaccel_device={gpu_index}"]
    return args


def parse_search_output(stdout: str, metric: str) -> SearchResult:
    attempts: list[dict[str, Any]] = []
    for line in stdout.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        kind = event.get("type")
        if kind == "sample-encode-done":
            attempts.append({k: event.get(k) for k in ("crf", "vmaf", "xpsnr", "predicted_encode_percent")})
        elif kind == "crf-search-done":
            return SearchResult(
                crf=float(event["crf"]),
                score=float(event.get(metric) or event.get("vmaf") or event.get("xpsnr") or 0),
                metric=metric,
                predicted_percent=float(event.get("predicted_encode_percent") or 0),
                predicted_size=event.get("predicted_encode_size"),
                predicted_seconds=event.get("predicted_encode_seconds"),
                attempts=attempts,
            )
        elif kind == "crf-search-error":
            raise CrfSearchFailed(str(event.get("message") or "crf-search failed"))
    raise CrfSearchFailed("ab-av1 reported no result")


async def crf_search(
    options: EncodeOptions,
    source: Path,
    *,
    temp_dir: Path,
    gpu_index: int | None = None,
    on_progress: Progress | None = None,
    gpu_decode: bool = True,
) -> SearchResult:
    binary = ab_av1_binary()
    if binary is None:
        raise RuntimeError("ab-av1 is not installed on this backend")
    argv = [binary, "crf-search", "-i", str(source), *_common_args(options, gpu_index, gpu_decode)]
    if options.metric == "xpsnr":
        argv += ["--min-xpsnr", str(options.min_xpsnr)]
    else:
        argv += ["--min-vmaf", str(options.min_vmaf)]
    argv += ["--max-encoded-percent", str(options.max_encoded_percent)]
    if options.samples:
        argv += ["--samples", str(options.samples)]
    if options.sample_duration:
        argv += ["--sample-duration", options.sample_duration]
    argv += ["--temp-dir", str(temp_dir), "--cache", "false", "--stdout-format", "json"]
    label = options.metric.upper()
    last: dict[str, str | None] = {"tried": None}

    def on_line(line: str) -> None:
        if (found := _CRF_SCORE.search(line)):
            last["tried"] = f"CRF {found.group(1)} gave {label} {float(found.group(3)):.2f} at {found.group(4)}% size"
        bar = parse_bar(line)
        if bar is None or on_progress is None:
            return
        parts = []
        if bar.crf:
            stage = {"enc": "encoding", "encoding": "encoding", "vmaf": "scoring", "xpsnr": "scoring"}.get(bar.stage or "", bar.stage)
            parts.append(f"Trying CRF {bar.crf}, sample {bar.sample}" + (f" ({stage})" if stage else ""))
        if bar.eta is not None:
            parts.append(f"{int(bar.eta)}s left")
        if last["tried"]:
            parts.append(f"last: {last['tried']}")
        on_progress(bar.fraction, " · ".join(parts) or "Starting CRF search")

    code, stdout = await run_on_pty(
        argv, on_line, env=ab_av1_env(), capture_stdout=True, timeout=SEARCH_TIMEOUT
    )
    if code != 0 and '"type"' not in stdout:
        # A crash, not a search that found no CRF: worth another try.
        raise RuntimeError(f"ab-av1 crf-search exited {code} without a result")
    result = parse_search_output(stdout, options.metric)
    if code != 0:
        raise CrfSearchFailed(f"ab-av1 crf-search exited {code}")
    return result


async def ab_av1_encode(
    options: EncodeOptions,
    source: Path,
    crf: float,
    output: Path,
    *,
    gpu_index: int | None = None,
    on_progress: Progress | None = None,
    gpu_decode: bool = True,
) -> None:
    binary = ab_av1_binary()
    if binary is None:
        raise RuntimeError("ab-av1 is not installed on this backend")
    argv = [
        binary, "encode", "-i", str(source), *_common_args(options, gpu_index, gpu_decode),
        "--crf", f"{crf:g}", "--acodec", options.audio, "--verify", "-o", str(output),
    ]
    if options.audio != "copy":
        argv += ["--enc", f"b:a={options.audio_bitrate}"]
    tail: list[str] = []

    def on_line(line: str) -> None:
        nonlocal tail
        bar = parse_bar(line)
        if bar is not None:
            fraction, fps, eta = bar.fraction, bar.fps, bar.eta
            if on_progress is not None:
                parts = [f"CRF {crf:g}"]
                if fps:
                    parts.append(f"{fps:g} fps")
                if eta is not None:
                    parts.append(f"{int(eta)}s left")
                on_progress(fraction, " · ".join(parts))
        elif "verifying" in line and on_progress is not None:
            on_progress(1.0, "Verifying the encode")
        else:
            tail = [*tail[-9:], line]

    code, _ = await run_on_pty(argv, on_line, env=ab_av1_env())
    if code != 0 or not output.is_file():
        output.unlink(missing_ok=True)
        raise RuntimeError(f"ab-av1 encode failed ({code}): {' | '.join(tail)[-500:]}")


# --------------------------------------------------------------- the choice


@dataclass(slots=True)
class EncodeOutcome:
    """What to upload: ``path`` (an encode in the work dir) or the original when None."""

    path: Path | None
    info: dict[str, Any]


def _work_file(source: Path, suffix: str) -> Path:
    return work_dir() / f"{source.stem}.{os.getpid()}.{os.urandom(4).hex()}{suffix}"


async def _gpu_then_cpu(
    options: EncodeOptions, info: dict[str, Any], step: Callable[[bool], Awaitable[T]]
) -> T:
    """Run ``step`` decoding on the GPU (NVENC only); once more on the CPU if that fails.

    NVDEC cannot decode every source, and with frames kept on the GPU ffmpeg
    fails instead of falling back by itself."""
    if encoder_family(options.encoder) != "nvenc":
        return await step(False)
    try:
        result = await step(True)
    except RuntimeError as exc:
        logger.info("GPU decoding failed (%s); decoding on the CPU", str(exc)[:200])
        info["decode"] = "cpu"
        return await step(False)
    info.setdefault("decode", "gpu")
    return result


async def prepare_upload(
    options: EncodeOptions,
    source: Path,
    *,
    gpu_index: int | None = None,
    on_search: Progress | None = None,
    on_encode: Progress | None = None,
) -> EncodeOutcome:
    """Encode ``source`` in RAM when there is room (else on disk), or keep the original.

    The caller hands the encode to :func:`discard` once it is uploaded."""
    source_bytes = source.stat().st_size
    worst = options.max_encoded_percent / 100 if options.mode == "crf_search" else 1.0
    reservation = await asyncio.to_thread(reserve_work_dir, int(source_bytes * worst * 1.1))
    token = _current_dir.set(reservation.directory)
    try:
        outcome = await _prepare_upload(
            options, source, gpu_index=gpu_index, on_search=on_search, on_encode=on_encode
        )
    except BaseException:
        reservation.release()
        raise
    finally:
        _current_dir.reset(token)
    outcome.info["work_dir"] = "ram" if reservation.in_ram else "disk"
    if outcome.path is None:
        reservation.release()
    else:
        with _reservations_lock:
            _held[str(outcome.path)] = reservation
    return outcome


async def _prepare_upload(
    options: EncodeOptions,
    source: Path,
    *,
    gpu_index: int | None = None,
    on_search: Progress | None = None,
    on_encode: Progress | None = None,
) -> EncodeOutcome:
    """Encode ``source`` as ``options`` asks, or say why the original goes up.

    Raises only for failures worth retrying (a crashed ffmpeg); a video that
    cannot be improved, or an encode that fails verification, goes up as is."""
    source_bytes = source.stat().st_size
    info: dict[str, Any] = {"mode": options.mode, "encoder": options.encoder, "source_bytes": source_bytes}
    codec = await video_codec(source)
    info["source_codec"] = codec
    if codec is None:
        return EncodeOutcome(None, {**info, "kept_original": "no video stream"})

    output = _work_file(source, f".{options.container}")
    if options.mode == "crf_search":
        if codec == "av1":
            return EncodeOutcome(None, {**info, "kept_original": "already AV1"})
        temp_dir = work_dir() / f"samples-{os.getpid()}-{os.urandom(4).hex()}"
        temp_dir.mkdir(parents=True, exist_ok=True)
        try:
            result = await _gpu_then_cpu(
                options, info,
                lambda gpu_decode: crf_search(
                    options, source, temp_dir=temp_dir, gpu_index=gpu_index,
                    on_progress=on_search, gpu_decode=gpu_decode,
                ),
            )
        except CrfSearchFailed as exc:
            target = options.min_xpsnr if options.metric == "xpsnr" else options.min_vmaf
            return EncodeOutcome(None, {
                **info,
                "kept_original": f"no CRF reaches {options.metric.upper()} {target:g} within {options.max_encoded_percent:g}% ({exc})",
            })
        finally:
            shutil.rmtree(temp_dir, ignore_errors=True)
        info.update(
            crf=result.crf,
            metric=result.metric,
            score=round(result.score, 2),
            predicted_percent=round(result.predicted_percent, 1),
            attempts=len(result.attempts),
        )
        await _gpu_then_cpu(
            options, info,
            lambda gpu_decode: ab_av1_encode(
                options, source, result.crf, output, gpu_index=gpu_index,
                on_progress=on_encode, gpu_decode=gpu_decode,
            ),
        )
    else:
        info["quality"] = options.quality
        encoded = await _gpu_then_cpu(
            options, info,
            lambda gpu_decode: encode(
                options, source, gpu_index=gpu_index, gpu_decode=gpu_decode,
                on_progress=(lambda fraction: on_encode(fraction, f"Quality {options.quality}")) if on_encode else None,
            ),
        )
        if encoded is None:
            return EncodeOutcome(None, {**info, "kept_original": "encode was not smaller"})
        output = encoded
        if on_encode is not None:
            on_encode(1.0, "Verifying the encode")
        problem = await verify_encode(source, output, options.encoder)
        if problem is not None:
            output.unlink(missing_ok=True)
            return EncodeOutcome(None, {**info, "kept_original": f"encode failed verification: {problem}"})

    encoded_bytes = output.stat().st_size
    if encoded_bytes >= source_bytes:
        output.unlink(missing_ok=True)
        return EncodeOutcome(None, {**info, "kept_original": "encode was not smaller"})
    info.update(encoded_bytes=encoded_bytes, percent=round(encoded_bytes * 100 / source_bytes, 1))
    return EncodeOutcome(output, info)
