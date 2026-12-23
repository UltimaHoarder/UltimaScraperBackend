"""What this host can encode and how busy its GPUs are.

``probe_encoders`` asks ffmpeg for its video encoders and test-encodes one
frame with each hardware one, since ffmpeg lists QSV, AMF and VAAPI builds on
machines without that hardware (and NVENC AV1 on GPUs that lack it). The
result is cached for the process.

``collect_gpus`` samples each GPU: NVIDIA through ``nvidia-smi``, AMD through
sysfs, Intel through one ``intel_gpu_top -J`` sample when installed. A missing
tool means no GPUs of that vendor, never an error.

Every backend process that runs uploads publishes both to Redis under
``ultimascraper:backend:media:<backend_id>``, so the cluster's encoders and GPU
load are visible from any API, worker-only hosts included.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
import threading
import time
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

MEDIA_KEY_PREFIX = "ultimascraper:backend:media:"
MEDIA_TTL_SECONDS = 90
PROBE_TIMEOUT = 20.0
SAMPLE_TTL_SECONDS = 5.0
VIDEO_CODECS = ("av1", "hevc", "h264", "vp9")
HW_FAMILIES = ("nvenc", "qsv", "vaapi", "amf")
# Admission: a GPU takes new encodes only below these.
MAX_ENCODER_UTIL = float(os.environ.get("USR_UPLOAD_MAX_ENCODER_UTIL", "85"))
MAX_ENCODE_SESSIONS = int(os.environ.get("USR_UPLOAD_MAX_ENCODE_SESSIONS", "3"))


@dataclass(slots=True)
class GpuStats:
    index: int
    vendor: str
    name: str
    utilization_percent: float | None = None
    encoder_percent: float | None = None
    memory_used_bytes: int | None = None
    memory_total_bytes: int | None = None
    temperature_c: float | None = None
    encode_sessions: int | None = None
    device: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(slots=True)
class EncoderInfo:
    name: str
    codec: str
    hardware: bool
    family: str
    description: str = ""


@dataclass(slots=True)
class MediaCapabilities:
    backend_id: str
    encoders: list[EncoderInfo] = field(default_factory=list)
    gpus: list[GpuStats] = field(default_factory=list)
    megatools: bool = False
    ffmpeg: bool = False
    # ab-av1 version, and the scores its ffmpeg can compute for a CRF search.
    ab_av1: str | None = None
    quality_metrics: list[str] = field(default_factory=list)
    updated_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat())

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


# ------------------------------------------------------------------ encoders


def parse_encoder_list(output: str) -> list[EncoderInfo]:
    """Video encoders for the codecs uploads offer, from ``ffmpeg -encoders``."""
    found: list[EncoderInfo] = []
    for line in output.splitlines():
        parts = line.split(None, 2)
        if len(parts) < 3 or not parts[0].startswith("V") or len(parts[0]) != 6:
            continue
        name, description = parts[1], parts[2]
        codec = next(
            (c for c in VIDEO_CODECS if f"(codec {c})" in description),
            None,
        )
        if codec is None or name.endswith(("_v4l2m2m", "rgb", "_mf", "_vulkan", "_videotoolbox")):
            continue
        family = next((f for f in HW_FAMILIES if name.endswith(f"_{f}")), "software")
        found.append(
            EncoderInfo(
                name=name,
                codec=codec,
                hardware=family != "software",
                family=family,
                description=description.split(" (codec")[0].strip(),
            )
        )
    return found


def _render_node() -> str | None:
    nodes = sorted(Path("/dev/dri").glob("renderD*")) if Path("/dev/dri").is_dir() else []
    return str(nodes[0]) if nodes else None


def _test_encode(ffmpeg: str, encoder: EncoderInfo) -> bool:
    command = [ffmpeg, "-hide_banner", "-loglevel", "error"]
    if encoder.family == "vaapi":
        node = _render_node()
        if node is None:
            return False
        command += ["-vaapi_device", node]
    command += ["-f", "lavfi", "-i", "color=black:s=256x256:d=0.1", "-frames:v", "1"]
    if encoder.family == "vaapi":
        command += ["-vf", "format=nv12,hwupload"]
    command += ["-c:v", encoder.name, "-f", "null", "-"]
    try:
        return subprocess.run(command, capture_output=True, timeout=PROBE_TIMEOUT, check=False).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


_encoders: list[EncoderInfo] | None = None
_encoders_lock = threading.Lock()


def probe_encoders(ffmpeg: str = "ffmpeg") -> list[EncoderInfo]:
    """Encoders that actually work here. Blocking; cached for the process."""
    global _encoders
    with _encoders_lock:
        if _encoders is not None:
            return _encoders
        if shutil.which(ffmpeg) is None:
            _encoders = []
            return _encoders
        try:
            listed = subprocess.run(
                [ffmpeg, "-hide_banner", "-encoders"],
                capture_output=True, text=True, timeout=PROBE_TIMEOUT, check=False,
            ).stdout
        except (OSError, subprocess.TimeoutExpired):
            listed = ""
        working: list[EncoderInfo] = []
        for encoder in parse_encoder_list(listed):
            # Software encoders that ffmpeg lists are built in; only hardware needs proof.
            if not encoder.hardware or _test_encode(ffmpeg, encoder):
                working.append(encoder)
        _encoders = working
        return _encoders


# ----------------------------------------------------------------------- GPUs


NVIDIA_QUERY = (
    "index,name,utilization.gpu,utilization.encoder,memory.used,memory.total,"
    "temperature.gpu,encoder.stats.sessionCount"
)


def _number(value: str) -> float | None:
    value = value.strip()
    if not value or value.startswith("[") or value.upper() in {"N/A", "[N/A]"}:
        return None
    try:
        return float(value)
    except ValueError:
        return None


def parse_nvidia_smi(output: str) -> list[GpuStats]:
    gpus: list[GpuStats] = []
    for line in output.strip().splitlines():
        fields = [part.strip() for part in line.split(",")]
        if len(fields) < 8:
            continue
        index = _number(fields[0])
        memory_used, memory_total = _number(fields[4]), _number(fields[5])
        sessions = _number(fields[7])
        gpus.append(
            GpuStats(
                index=int(index) if index is not None else len(gpus),
                vendor="nvidia",
                name=fields[1],
                utilization_percent=_number(fields[2]),
                encoder_percent=_number(fields[3]),
                memory_used_bytes=int(memory_used * 1024**2) if memory_used is not None else None,
                memory_total_bytes=int(memory_total * 1024**2) if memory_total is not None else None,
                temperature_c=_number(fields[6]),
                encode_sessions=int(sessions) if sessions is not None else None,
            )
        )
    return gpus


def _nvidia() -> list[GpuStats]:
    binary = shutil.which("nvidia-smi")
    if binary is None:
        return []
    try:
        result = subprocess.run(
            [binary, f"--query-gpu={NVIDIA_QUERY}", "--format=csv,noheader,nounits"],
            capture_output=True, text=True, timeout=5, check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return []
    return parse_nvidia_smi(result.stdout) if result.returncode == 0 else []


def _read(path: Path) -> str | None:
    try:
        return path.read_text().strip()
    except OSError:
        return None


def collect_drm(root: Path = Path("/sys/class/drm"), offset: int = 0) -> list[GpuStats]:
    """AMD (busy %, VRAM) and Intel (presence) GPUs from sysfs."""
    gpus: list[GpuStats] = []
    if not root.is_dir():
        return gpus
    for card in sorted(root.glob("card[0-9]*")):
        if "-" in card.name:
            continue  # Connectors such as card1-DP-1.
        device = card / "device"
        vendor_id = (_read(device / "vendor") or "").lower()
        if vendor_id == "0x1002":
            vram_used = _read(device / "mem_info_vram_used")
            vram_total = _read(device / "mem_info_vram_total")
            busy = _read(device / "gpu_busy_percent")
            gpus.append(
                GpuStats(
                    index=offset + len(gpus),
                    vendor="amd",
                    name=_read(device / "product_name") or "AMD GPU",
                    utilization_percent=float(busy) if busy and busy.isdigit() else None,
                    memory_used_bytes=int(vram_used) if vram_used and vram_used.isdigit() else None,
                    memory_total_bytes=int(vram_total) if vram_total and vram_total.isdigit() else None,
                    device=card.name,
                )
            )
        elif vendor_id == "0x8086":
            gpus.append(GpuStats(index=offset + len(gpus), vendor="intel", name="Intel GPU", device=card.name))
    return gpus


def _intel_busy() -> float | None:
    binary = shutil.which("intel_gpu_top")
    if binary is None:
        return None
    try:
        result = subprocess.run(
            [binary, "-J", "-s", "500", "-o", "-"], capture_output=True, text=True, timeout=3, check=False
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        output = getattr(exc, "stdout", None) or ""
        result = None
    else:
        output = result.stdout
    text = output.decode() if isinstance(output, bytes) else str(output)
    start = text.find("{")
    if start < 0:
        return None
    try:
        sample = json.JSONDecoder().raw_decode(text[start:])[0]
    except ValueError:
        return None
    engines = sample.get("engines") or {}
    busy = [float(e.get("busy", 0)) for name, e in engines.items() if "Video" in name]
    return max(busy) if busy else None


def collect_gpus() -> list[GpuStats]:
    """A fresh sample of every GPU. Blocking."""
    gpus = _nvidia()
    drm = [gpu for gpu in collect_drm(offset=len(gpus)) if gpu.vendor != "nvidia"]
    for gpu in drm:
        if gpu.vendor == "intel":
            gpu.encoder_percent = _intel_busy()
    return [*gpus, *drm]


_sample: tuple[float, list[GpuStats]] | None = None
_sample_lock = threading.Lock()


def cached_gpus() -> list[GpuStats]:
    """GPU sample at most ``SAMPLE_TTL_SECONDS`` old. Blocking."""
    global _sample
    with _sample_lock:
        if _sample is not None and time.monotonic() - _sample[0] < SAMPLE_TTL_SECONDS:
            return _sample[1]
        gpus = collect_gpus()
        _sample = (time.monotonic(), gpus)
        return gpus


# ------------------------------------------------------------------ admission


_VENDOR_FAMILIES = {"nvenc": "nvidia", "amf": "amd", "qsv": "intel", "vaapi": None}


def gpu_has_room(gpu: GpuStats) -> bool:
    if gpu.encoder_percent is not None and gpu.encoder_percent >= MAX_ENCODER_UTIL:
        return False
    if gpu.encode_sessions is not None and gpu.encode_sessions >= MAX_ENCODE_SESSIONS:
        return False
    return True


def pick_gpu(family: str, gpus: list[GpuStats]) -> GpuStats | None:
    """The least busy GPU that runs ``family`` encoders and has room."""
    vendor = _VENDOR_FAMILIES.get(family)
    candidates = [g for g in gpus if (vendor is None or g.vendor == vendor) and gpu_has_room(g)]
    if not candidates:
        return None
    return min(candidates, key=lambda g: (g.encoder_percent or 0.0, g.encode_sessions or 0, g.utilization_percent or 0.0))


def encode_capabilities(encoders: list[EncoderInfo], gpus: list[GpuStats]) -> list[str]:
    """``encoder:<name>`` for each encoder this host may take work for now.

    Software encoders are always offered; a hardware one only while a GPU of
    its vendor has room, so encode work spreads to the least busy GPU host.
    """
    offered: list[str] = []
    for encoder in encoders:
        if not encoder.hardware:
            offered.append(f"encoder:{encoder.name}")
            continue
        vendor = _VENDOR_FAMILIES.get(encoder.family)
        if encoder.family == "vaapi" and not gpus:
            offered.append(f"encoder:{encoder.name}")  # No sampler for it; trust the probe.
        elif pick_gpu(encoder.family, gpus) is not None or (vendor and not any(g.vendor == vendor for g in gpus)):
            offered.append(f"encoder:{encoder.name}")
    return offered


_crf_search: tuple[str | None, list[str]] | None = None


def probe_crf_search() -> tuple[str | None, list[str]]:
    """(ab-av1 version, metrics) for CRF searches. Blocking; cached.

    VMAF needs an ffmpeg built with libvmaf; XPSNR is in ffmpeg 7.1+."""
    global _crf_search
    with _encoders_lock:
        if _crf_search is not None:
            return _crf_search
        from .encoding import ab_av1_binary, ab_av1_env

        binary = ab_av1_binary()
        version: str | None = None
        metrics: list[str] = []
        if binary is not None:
            env = ab_av1_env()
            try:
                version = subprocess.run(
                    [binary, "--version"], capture_output=True, text=True, timeout=PROBE_TIMEOUT, check=False, env=env
                ).stdout.strip().removeprefix("ab-av1 ") or None
                filters = subprocess.run(
                    ["ffmpeg", "-hide_banner", "-filters"],
                    capture_output=True, text=True, timeout=PROBE_TIMEOUT, check=False, env=env,
                ).stdout
            except (OSError, subprocess.TimeoutExpired):
                filters = ""
            names = {line.split()[1] for line in filters.splitlines() if len(line.split()) > 2}
            if "libvmaf" in names:
                metrics.append("vmaf")
            if "xpsnr" in names:
                metrics.append("xpsnr")
        _crf_search = (version, metrics)
        return _crf_search


def capabilities_snapshot(backend_id: str) -> MediaCapabilities:
    """Blocking: probes once per process, samples GPUs at most every 5 s."""
    from .providers.mega import MegaProvider

    encoders = probe_encoders()
    ab_av1, metrics = probe_crf_search()
    return MediaCapabilities(
        backend_id=backend_id,
        encoders=encoders,
        gpus=cached_gpus(),
        megatools=MegaProvider().available(),
        ffmpeg=shutil.which("ffmpeg") is not None,
        ab_av1=ab_av1,
        quality_metrics=metrics if ab_av1 else [],
    )


_PUBLISH_EVERY = 30.0
_last_publish: dict[str, float] = {}


async def worker_capabilities(backend_id: str, redis: Any | None) -> list[str]:
    """Capabilities a worker claims upload work with, publishing them as it goes.

    ``upload:<host>`` for each host it can reach (Mega needs megatools),
    ``backend:<id>`` so a part pinned to this backend runs here, and the
    encoders it may take work for right now.
    """
    import asyncio

    snapshot = await asyncio.to_thread(capabilities_snapshot, backend_id)
    offered = ["upload:gofile", f"backend:{backend_id}"]
    if snapshot.megatools:
        offered.append("upload:mega")
    if snapshot.ffmpeg:
        offered.extend(encode_capabilities(snapshot.encoders, snapshot.gpus))
        offered.extend(f"crf-search:{metric}" for metric in snapshot.quality_metrics)
    now = time.monotonic()
    if redis is not None and now - _last_publish.get(backend_id, 0.0) >= _PUBLISH_EVERY:
        _last_publish[backend_id] = now
        try:
            await publish(redis, snapshot)
        except Exception:  # noqa: BLE001 - telemetry only
            logger.debug("Could not publish media capabilities", exc_info=True)
    return offered


def media_key(backend_id: str) -> str:
    return f"{MEDIA_KEY_PREFIX}{backend_id}"


async def publish(redis: Any, snapshot: MediaCapabilities) -> None:
    await redis.set(media_key(snapshot.backend_id), json.dumps(snapshot.to_dict()), ex=MEDIA_TTL_SECONDS)


async def read_cluster(redis: Any) -> list[dict[str, Any]]:
    """Every backend's last published capabilities."""
    result: list[dict[str, Any]] = []
    for key in sorted(await redis.keys(f"{MEDIA_KEY_PREFIX}*")):
        raw = await redis.get(key)
        if not raw:
            continue
        try:
            result.append(json.loads(raw))
        except ValueError:
            continue
    return result
