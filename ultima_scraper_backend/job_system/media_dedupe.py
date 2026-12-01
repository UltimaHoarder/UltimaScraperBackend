"""Free the space taken by media saved more than once, by hardlinking the copies.

One upload can belong to a post and a story kept as a highlight, and each
content type has its own folder, so the same media id was downloaded once per
folder. Downloads reuse an existing copy now (see shared_media), but files saved
before that are separate copies. The archive records every path a media id was
saved to (``filepaths``), so they are found without walking the drives.

For each media id with more than one path:

* a path this backend can't see (saved by another host, or gone) is *missing*;
* a file changed in the last few minutes is *recent*: a download may be writing;
* copies on one filesystem that already share an inode are *already linked*;
* other copies on that filesystem are *linkable* once a full hash of both
  files matches the kept copy, else they *differ* and are left alone;
* copies on another filesystem can't be hardlinked and are only reported;
* a path under an ignored mount (or folder) is *ignored*: never read or linked.

Linking swaps the duplicate for a hardlink to the kept copy atomically (a link
under a temporary name, then a rename over it), so every path keeps working
and the ``filepaths`` rows stay as they are.
"""

from __future__ import annotations

import contextlib
import errno
import hashlib
import heapq
import logging
import os
import stat as stat_module
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

logger = logging.getLogger(__name__)

# A download may still be writing a file this young.
RECENT_SECONDS = 10 * 60
HASH_CHUNK = 1024 * 1024
BATCH_SIZE = 5000
TOP_GROUPS = 500
FAILURE_LIMIT = 200
WORKERS = 4
TEMP_SUFFIX = ".dedupe-tmp"

FileState = Literal[
    "keep", "linkable", "linked", "already_linked", "other_filesystem", "differs", "missing", "recent", "ignored"
]
# Where a link can't be made; the copy stays as it is.
_UNLINKABLE = (errno.EXDEV, errno.EPERM, errno.EMLINK, errno.ENOTSUP, errno.EOPNOTSUPP, errno.EACCES, errno.EROFS)


class ScanCancelled(Exception):
    """The scan or run was cancelled from the WebUI."""


@dataclass(frozen=True)
class Observed:
    """A file as it was when it was checked; linking refuses if it changed since."""

    path: str
    dev: int
    ino: int
    size: int
    mtime_ns: int
    nlink: int

    @property
    def identity(self) -> tuple[int, int, int, int]:
        return (self.dev, self.ino, self.size, self.mtime_ns)


def observe(path: str) -> Observed | None:
    """The file at *path*, or None when it isn't a regular file this backend can read."""
    try:
        info = os.stat(path)
    except OSError:
        return None
    if not stat_module.S_ISREG(info.st_mode):
        return None
    return Observed(path, info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_nlink)


@dataclass
class GroupFile:
    path: str
    state: FileState
    size: int = 0
    reason: str = ""


@dataclass
class GroupResult:
    media_id: int
    files: list[GroupFile] = field(default_factory=list[GroupFile])

    def bytes_in(self, *states: FileState) -> int:
        return sum(item.size for item in self.files if item.state in states)

    def count(self, *states: FileState) -> int:
        return sum(1 for item in self.files if item.state in states)


class HashCache:
    """Full-file hashes, keyed by what identifies a file's current content.

    A kept copy shared by many groups is read once; a file changed since it was
    hashed has a new key and is read again.
    """

    def __init__(self, limit: int = 200_000) -> None:
        self._hashes: dict[tuple[int, int, int, int], bytes] = {}
        self._limit = limit
        self._lock = threading.Lock()
        self.bytes_read = 0

    def digest(self, item: Observed) -> bytes:
        with self._lock:
            known = self._hashes.get(item.identity)
        if known is not None:
            return known
        hasher = hashlib.blake2b(digest_size=32)
        read = 0
        with open(item.path, "rb") as handle:
            while chunk := handle.read(HASH_CHUNK):
                hasher.update(chunk)
                read += len(chunk)
        digest = hasher.digest()
        with self._lock:
            self.bytes_read += read
            if len(self._hashes) >= self._limit:
                self._hashes.clear()
            self._hashes[item.identity] = digest
        return digest


# Shared by scans and runs in this process, so a run can skip rereading files a
# scan just hashed (and that haven't changed since).
_hash_cache = HashCache()


# Mounts that hold no media: kernel, container and package filesystems.
_PSEUDO_FILESYSTEMS = frozenset(
    {
        "autofs", "binfmt_misc", "bpf", "cgroup", "cgroup2", "configfs", "debugfs", "devpts", "devtmpfs",
        "efivarfs", "fusectl", "hugetlbfs", "mqueue", "nsfs", "proc", "pstore", "ramfs", "rpc_pipefs",
        "securityfs", "squashfs", "sysfs", "tmpfs", "tracefs",
    }
)
_SYSTEM_PREFIXES = ("/proc", "/sys", "/dev", "/run", "/boot", "/var/lib/snapd", "/snap")


@dataclass(frozen=True)
class Mount:
    path: str
    fstype: str
    source: str


def _unescape_mount(value: str) -> str:
    """mountinfo writes spaces, tabs and backslashes in paths as octal escapes."""
    return value.replace("\\040", " ").replace("\\011", "\t").replace("\\012", "\n").replace("\\134", "\\")


def list_mounts(mountinfo: str = "/proc/self/mountinfo") -> list[Mount]:
    """The filesystems this backend sees that could hold media, by mount point."""
    try:
        lines = Path(mountinfo).read_text().splitlines()
    except OSError:
        return []
    mounts: dict[str, Mount] = {}
    for line in lines:
        before, sep, after = line.partition(" - ")
        fields, tail = before.split(), after.split()
        if not sep or len(fields) < 5 or len(tail) < 2:
            continue
        path, fstype = _unescape_mount(fields[4]), tail[0]
        if fstype in _PSEUDO_FILESYSTEMS or any(path == p or path.startswith(p + "/") for p in _SYSTEM_PREFIXES):
            continue
        # A later mount over the same point hides the earlier one.
        mounts[path] = Mount(path, fstype, _unescape_mount(tail[1]))
    return sorted(mounts.values(), key=lambda mount: mount.path)


def normalise_ignored(paths: Iterable[str]) -> tuple[str, ...]:
    """Absolute, tidy and unique; a relative or root path would ignore everything or nothing."""
    tidy = {os.path.normpath(path.strip()) for path in paths if path and path.strip()}
    return tuple(sorted(path for path in tidy if os.path.isabs(path) and path != "/"))


def is_under(path: str, roots: Iterable[str]) -> bool:
    return any(path == root or path.startswith(root.rstrip("/") + "/") for root in roots)


def mount_of(path: str, mount_points: Iterable[str]) -> str | None:
    """The deepest mount point holding *path*."""
    best: str | None = None
    for point in mount_points:
        if (is_under(path, (point,)) or point == "/") and (best is None or len(point) > len(best)):
            best = point
    return best


def _keeper_order(item: Observed) -> tuple[int, int, str]:
    """Most links first (it is already shared), then the oldest, then by path."""
    return (-item.nlink, item.mtime_ns, item.path)


def plan_group(
    media_id: int,
    paths: Iterable[str],
    *,
    now: float | None = None,
    hashes: HashCache | None = None,
    stat: Callable[[str], Observed | None] = observe,
    ignored: tuple[str, ...] = (),
) -> tuple[GroupResult, list[tuple[Observed, Observed]]]:
    """Classify one media id's copies; returns the result and the verified
    (kept copy, duplicate) pairs that can be linked. Paths under *ignored* are
    listed but never touched."""
    now = time.time() if now is None else now
    hashes = hashes or _hash_cache
    result = GroupResult(media_id)
    present: list[Observed] = []
    for path in dict.fromkeys(paths):
        if ignored and is_under(path, ignored):
            result.files.append(GroupFile(path, "ignored"))
            continue
        item = stat(path)
        if item is None:
            result.files.append(GroupFile(path, "missing"))
        elif item.mtime_ns / 1e9 > now - RECENT_SECONDS:
            result.files.append(GroupFile(path, "recent", item.size))
        else:
            present.append(item)

    by_device: dict[int, list[Observed]] = {}
    for item in present:
        by_device.setdefault(item.dev, []).append(item)
    # The filesystem holding the most copies keeps its copy; one copy on each
    # other filesystem is space a hardlink can't reclaim.
    devices = sorted(by_device.values(), key=lambda items: (-len(items), min(_keeper_order(i) for i in items)))
    pairs: list[tuple[Observed, Observed]] = []
    for index, items in enumerate(devices):
        items.sort(key=_keeper_order)
        keeper = items[0]
        result.files.append(GroupFile(keeper.path, "keep" if index == 0 else "other_filesystem", keeper.size))
        for item in items[1:]:
            if item.ino == keeper.ino:
                result.files.append(GroupFile(item.path, "already_linked", item.size))
                continue
            reason = ""
            if item.size != keeper.size:
                reason = "different size"
            else:
                try:
                    if hashes.digest(item) != hashes.digest(keeper):
                        reason = "different content"
                except OSError as exc:
                    reason = f"unreadable: {exc.strerror or exc}"
            if reason:
                result.files.append(GroupFile(item.path, "differs", item.size, reason))
            else:
                result.files.append(GroupFile(item.path, "linkable", item.size))
                pairs.append((keeper, item))
    return result, pairs


def link_into_place(keeper: Observed, duplicate: Observed) -> tuple[bool, str, int]:
    """Replace *duplicate* with a hardlink to *keeper*.

    Both must be unchanged since they were verified. Returns whether it was
    linked, why not, and the bytes freed (none when the duplicate still had
    other links of its own).
    """
    now_keeper = observe(keeper.path)
    now_duplicate = observe(duplicate.path)
    if now_keeper is None or now_duplicate is None:
        return False, "file is gone", 0
    if now_keeper.identity != keeper.identity or now_duplicate.identity != duplicate.identity:
        return False, "changed since it was checked", 0
    if now_keeper.dev != now_duplicate.dev:
        return False, "on another filesystem", 0
    if now_keeper.ino == now_duplicate.ino:
        return False, "already linked", 0
    temporary = duplicate.path + TEMP_SUFFIX
    try:
        os.link(keeper.path, temporary)
    except FileExistsError:
        return False, f"{Path(temporary).name} is in the way", 0
    except OSError as exc:
        if exc.errno in _UNLINKABLE:
            return False, f"can't link here: {exc.strerror}", 0
        return False, str(exc), 0
    try:
        os.replace(temporary, duplicate.path)
    except OSError as exc:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        return False, str(exc), 0
    return True, "", duplicate.size if now_duplicate.nlink == 1 else 0


@dataclass
class DedupeReport:
    """What a scan found, or what a run did."""

    groups_checked: int = 0
    groups_with_duplicates: int = 0
    files: dict[str, int] = field(default_factory=dict[str, int])
    bytes: dict[str, int] = field(default_factory=dict[str, int])
    bytes_hashed: int = 0
    linked: int = 0
    freed_bytes: int = 0
    failed: list[dict[str, str]] = field(default_factory=list[dict[str, str]])
    failed_count: int = 0
    # Per mount point: copies seen there and the space hardlinking frees there.
    mounts: dict[str, dict[str, int]] = field(default_factory=dict[str, dict[str, int]])
    mount_points: tuple[str, ...] = field(default=(), repr=False)
    _top: list[tuple[int, int, dict[str, Any]]] = field(default_factory=list[tuple[int, int, dict[str, Any]]], repr=False)

    def add(self, group: GroupResult, top_limit: int = TOP_GROUPS) -> None:
        self.groups_checked += 1
        for item in group.files:
            self.files[item.state] = self.files.get(item.state, 0) + 1
            self.bytes[item.state] = self.bytes.get(item.state, 0) + item.size
            if item.state != "missing" and self.mount_points:
                point = mount_of(item.path, self.mount_points)
                if point is not None:
                    entry = self.mounts.setdefault(point, {"files": 0, "reclaimable_bytes": 0})
                    entry["files"] += 1
                    if item.state in ("linkable", "linked"):
                        entry["reclaimable_bytes"] += item.size
        reclaimable = group.bytes_in("linkable", "linked")
        if reclaimable or group.count("other_filesystem", "differs"):
            self.groups_with_duplicates += 1
        if reclaimable:
            entry = (reclaimable, group.media_id, _group_dict(group))
            if len(self._top) < top_limit:
                heapq.heappush(self._top, entry)
            elif entry[:2] > self._top[0][:2]:
                heapq.heapreplace(self._top, entry)

    def fail(self, path: str, reason: str) -> None:
        self.failed_count += 1
        if len(self.failed) < FAILURE_LIMIT:
            self.failed.append({"path": path, "reason": reason})

    def as_dict(self) -> dict[str, Any]:
        return {
            "groups_checked": self.groups_checked,
            "groups_with_duplicates": self.groups_with_duplicates,
            "files": dict(self.files),
            "bytes": dict(self.bytes),
            "bytes_hashed": self.bytes_hashed,
            "linked": self.linked,
            "freed_bytes": self.freed_bytes,
            "failed": list(self.failed),
            "failed_count": self.failed_count,
            "mounts": {point: dict(entry) for point, entry in self.mounts.items()},
            "top_groups": [entry[2] for entry in sorted(self._top, key=lambda e: e[:2], reverse=True)],
        }


def _group_dict(group: GroupResult) -> dict[str, Any]:
    return {
        "media_id": group.media_id,
        "reclaimable_bytes": group.bytes_in("linkable", "linked"),
        "files": [
            {"path": item.path, "state": item.state, "size": item.size, "reason": item.reason}
            for item in group.files
        ],
    }


def process_groups(
    groups: Iterable[tuple[int, list[str]]],
    *,
    apply: bool,
    checkpoint: Callable[[], None] | None = None,
    on_progress: Callable[[DedupeReport], None] | None = None,
    workers: int = WORKERS,
    hashes: HashCache | None = None,
    now: float | None = None,
    ignored: tuple[str, ...] = (),
    mount_points: tuple[str, ...] = (),
) -> DedupeReport:
    """Classify each media id's copies and, when *apply*, link the duplicates.

    Groups are checked *workers* at a time (the work is reading files);
    *checkpoint* runs between groups and raises ScanCancelled to stop. Paths
    under *ignored* are never read or linked.
    """
    hashes = hashes or _hash_cache
    report = DedupeReport(mount_points=mount_points)
    start_read = hashes.bytes_read
    lock = threading.Lock()

    def handle(media_id: int, paths: list[str]) -> None:
        group, pairs = plan_group(media_id, paths, now=now, hashes=hashes, ignored=ignored)
        failures: list[tuple[str, str]] = []
        linked = freed = 0
        if apply:
            outcome = {item.path: item for item in group.files}
            for keeper, duplicate in pairs:
                ok, reason, gained = link_into_place(keeper, duplicate)
                if ok:
                    outcome[duplicate.path].state = "linked"
                    linked += 1
                    freed += gained
                else:
                    outcome[duplicate.path].reason = reason
                    failures.append((duplicate.path, reason))
        with lock:
            report.add(group)
            report.linked += linked
            report.freed_bytes += freed
            for path, reason in failures:
                report.fail(path, reason)
            report.bytes_hashed = hashes.bytes_read - start_read

    with ThreadPoolExecutor(max_workers=workers) as pool:
        pending: set[Future[None]] = set()
        try:
            for media_id, paths in groups:
                if checkpoint is not None:
                    checkpoint()
                if len(pending) >= workers * 2:
                    done, pending = wait(pending, return_when=FIRST_COMPLETED)
                    for future in done:
                        _log_failure(future)
                    if on_progress is not None:
                        with lock:
                            on_progress(report)
                pending.add(pool.submit(handle, media_id, paths))
        finally:
            for future in wait(pending).done:
                _log_failure(future)
    if on_progress is not None:
        on_progress(report)
    return report


def _log_failure(future: Future[None]) -> None:
    exc = future.exception()
    if exc is not None:
        logger.warning("Checking a duplicate group failed: %s", exc)


DUPLICATES_SQL = (
    "SELECT media_id, array_agg(DISTINCT filepath) AS paths FROM filepaths "
    "WHERE downloaded AND media_id > :after "
    "GROUP BY media_id HAVING count(DISTINCT filepath) > 1 "
    "ORDER BY media_id LIMIT :limit"
)
CHOSEN_SQL = (
    "SELECT media_id, array_agg(DISTINCT filepath) AS paths FROM filepaths "
    "WHERE downloaded AND media_id = ANY(:ids) "
    "GROUP BY media_id HAVING count(DISTINCT filepath) > 1 ORDER BY media_id"
)

FetchBatch = Callable[[int, int], list[tuple[int, list[str]]]]


def iter_duplicate_groups(fetch: FetchBatch, batch_size: int = BATCH_SIZE) -> Iterator[tuple[int, list[str]]]:
    """Every media id saved under more than one path, a batch at a time in id
    order, so the database never builds one aggregate over the whole table."""
    after = 0
    while True:
        rows = fetch(after, batch_size)
        if not rows:
            return
        for media_id, paths in rows:
            yield int(media_id), [str(path) for path in paths]
        after = int(rows[-1][0])
        if len(rows) < batch_size:
            return


def site_batch_fetcher(site_name: str) -> FetchBatch:
    """Read duplicate groups from the site's ``filepaths`` table."""

    def fetch(after: int, limit: int) -> list[tuple[int, list[str]]]:
        from sqlalchemy import text

        from ultima_scraper_backend.database.factory import MultiSiteDatabaseManager

        site_db = MultiSiteDatabaseManager().get_or_create_manager(site_name.lower())
        with site_db.get_session() as session:
            rows = session.connection().execute(text(DUPLICATES_SQL), {"after": after, "limit": limit}).all()
        return [(int(row[0]), list(row[1])) for row in rows]

    return fetch


def site_chosen_groups(site_name: str, media_ids: list[int]) -> list[tuple[int, list[str]]]:
    """The duplicate groups of the chosen media ids, read fresh."""
    from sqlalchemy import text

    from ultima_scraper_backend.database.factory import MultiSiteDatabaseManager

    site_db = MultiSiteDatabaseManager().get_or_create_manager(site_name.lower())
    groups: list[tuple[int, list[str]]] = []
    for start in range(0, len(media_ids), BATCH_SIZE):
        chunk = media_ids[start : start + BATCH_SIZE]
        with site_db.get_session() as session:
            rows = session.connection().execute(text(CHOSEN_SQL), {"ids": chunk}).all()
        groups.extend((int(row[0]), list(row[1])) for row in rows)
    return groups
