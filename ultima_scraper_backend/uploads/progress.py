"""Live progress of each running upload part, kept in Redis.

The runner reports what its part is doing right now: which file, the phase
(``searching`` for a CRF, ``encoding``, ``uploading``), how far it is, its
speed and time left. Writes are throttled to about one a second and expire
on their own, so a part that died leaves nothing stale behind for long.
The upload's status endpoint merges these into each running part.
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import asdict, dataclass, field
from typing import Any

logger = logging.getLogger(__name__)

PROGRESS_KEY_PREFIX = "ultimascraper:upload:progress:"
PROGRESS_TTL_SECONDS = 120
PUBLISH_EVERY = 1.0
SPEED_WINDOW = 10.0

SEARCHING = "searching"
ENCODING = "encoding"
VERIFYING = "verifying"
UPLOADING = "uploading"


def progress_key(part_id: int) -> str:
    return f"{PROGRESS_KEY_PREFIX}{part_id}"


@dataclass(slots=True)
class FileProgress:
    file_id: int
    media_id: int
    name: str
    index: int
    count: int
    phase: str = UPLOADING
    percent: float | None = None
    detail: str | None = None
    bytes_done: int = 0
    bytes_total: int = 0
    speed_bps: float | None = None
    eta_seconds: float | None = None
    started_at: float = field(default_factory=time.time)


class PartProgress:
    """Throttled live progress for one part; a no-op without Redis."""

    def __init__(self, redis: Any | None, part_id: int, *, clock: Any = time.monotonic) -> None:
        self.redis = redis
        self.part_id = part_id
        self.clock = clock
        self.current: FileProgress | None = None
        self.files_done = 0
        self.bytes_done = 0
        self._last_publish = 0.0
        self._samples: list[tuple[float, int]] = []

    def start_file(self, file_id: int, media_id: int, name: str, *, index: int, count: int, size: int) -> None:
        self.current = FileProgress(file_id, media_id, name, index, count, bytes_total=size)
        self._samples = []

    def phase(self, phase: str, *, detail: str | None = None, percent: float | None = None, total: int | None = None) -> None:
        if self.current is None:
            return
        self.current.phase = phase
        self.current.detail = detail
        self.current.percent = percent
        self.current.speed_bps = None
        self.current.eta_seconds = None
        if phase == UPLOADING:
            self.current.bytes_done = 0
            if total is not None:
                self.current.bytes_total = total
            self._samples = []

    def update(
        self,
        *,
        percent: float | None = None,
        detail: str | None = None,
        bytes_done: int | None = None,
        eta_seconds: float | None = None,
        speed_bps: float | None = None,
    ) -> None:
        if self.current is None:
            return
        current = self.current
        if detail is not None:
            current.detail = detail
        if bytes_done is not None:
            current.bytes_done = bytes_done
            now = self.clock()
            self._samples = [(t, b) for t, b in self._samples if now - t <= SPEED_WINDOW] + [(now, bytes_done)]
            if speed_bps is None and len(self._samples) > 1:
                (t0, b0), (t1, b1) = self._samples[0], self._samples[-1]
                if t1 > t0:
                    speed_bps = max(b1 - b0, 0) / (t1 - t0)
            if current.bytes_total:
                percent = min(100.0, bytes_done * 100 / current.bytes_total)
                if eta_seconds is None and speed_bps:
                    eta_seconds = max(current.bytes_total - bytes_done, 0) / speed_bps
        if percent is not None:
            current.percent = round(percent, 1)
        if speed_bps is not None:
            current.speed_bps = speed_bps
        if eta_seconds is not None:
            current.eta_seconds = eta_seconds

    def finish_file(self, uploaded: int) -> None:
        self.files_done += 1
        self.bytes_done += uploaded
        self.current = None

    def snapshot(self) -> dict[str, Any]:
        return {
            "part_id": self.part_id,
            "files_done_here": self.files_done,
            "bytes_done_here": self.bytes_done,
            "current": asdict(self.current) if self.current else None,
            "updated_at": time.time(),
        }

    async def publish(self, *, force: bool = False) -> None:
        if self.redis is None:
            return
        now = self.clock()
        if not force and now - self._last_publish < PUBLISH_EVERY:
            return
        self._last_publish = now
        try:
            await self.redis.set(progress_key(self.part_id), json.dumps(self.snapshot()), ex=PROGRESS_TTL_SECONDS)
        except Exception:  # noqa: BLE001 - progress is best effort
            logger.debug("Could not publish upload progress", exc_info=True)

    async def clear(self) -> None:
        if self.redis is None:
            return
        try:
            await self.redis.delete(progress_key(self.part_id))
        except Exception:  # noqa: BLE001
            logger.debug("Could not clear upload progress", exc_info=True)


async def read_live(redis: Any | None, part_ids: list[int]) -> dict[int, dict[str, Any]]:
    if redis is None or not part_ids:
        return {}
    live: dict[int, dict[str, Any]] = {}
    for part_id in part_ids:
        try:
            raw = await redis.get(progress_key(part_id))
        except Exception:  # noqa: BLE001
            return live
        if raw:
            try:
                live[part_id] = json.loads(raw)
            except ValueError:
                continue
    return live
