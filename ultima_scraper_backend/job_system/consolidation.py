"""Merge a performer's folders into one: across drives, and across usernames.

A performer spills onto a second drive when theirs fills up (see
drive_selection), and a performer who changes their username gets a folder
under the new name beside the old one. Consolidation, started from the WebUI,
finds performers with more than one folder, plans where their files go, and
moves them once the plan has been previewed.

Folder names are matched to performers through the archive: a performer's
current username and the earlier ones it recorded. A name more than one
performer has used is left alone, since its folder could be either's. The
merged folder is named after the current username, so new downloads land in
it.

Only drives that already hold one of the performer's folders can take them:
the highest priority with room for every file wins, then the one already
holding the most bytes, so the least moves. A file whose name and size match
one in the target is a duplicate and the extra copy is deleted; a same-named
file of another size stays where it is and is listed. Files changed in the
last few minutes are left for a later run, since a download may be writing
them. The database's file paths follow each move.
"""

from __future__ import annotations

import errno
import logging
import os
import re
import shutil
import threading
import time
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from ultima_scraper_backend.config import DownloadPathSetup, Drive
from ultima_scraper_backend.job_system.drive_selection import (
    child_directories,
    compile_segment_matcher,
    flatten_drive_directories,
    get_performer_root_format,
    prepare_drive_root_for_scan,
    prepare_drive_root_for_storage,
)

logger = logging.getLogger(__name__)


def _usable_free(root: Path) -> int | None:
    """A drive's free bytes less what running downloads expect to write there;
    None when its space can't be read."""
    from ultima_scraper_backend.job_system import drive_reservations

    try:
        free = shutil.disk_usage(root.expanduser()).free
    except OSError:
        return None
    return free - drive_reservations.reserved_on(root.expanduser())

# A file changed this recently may still be arriving from a download.
RECENT_SECONDS = 600
# filepaths.filepath is VARCHAR(255).
PATH_LIMIT = 255
_PART_SUFFIX = ".consolidate.part"
# Files moved at once within a performer. Each move is a few round trips to a
# network drive, so running several hides most of that latency.
MOVE_WORKERS = 8
_LEGACY_PERFORMER_ROOT = Path("{site_name}/{first_username_letter}/{user_username}")

MoveKind = Literal["move", "duplicate", "conflict", "recent", "too_long", "same_file"]


def _identity(path: Path) -> tuple[int, int, int] | None:
    """Inode and timestamps: equal for one directory or file seen through two
    mounts of the same export, which must never count as two copies."""
    try:
        stat_result = path.stat()
    except OSError:
        return None
    return (stat_result.st_ino, stat_result.st_mtime_ns, stat_result.st_ctime_ns)


@dataclass(frozen=True)
class PerformerFolder:
    """One drive's copy of a performer folder."""

    root: Path
    relative_path: Path
    drive: Drive

    @property
    def path(self) -> Path:
        return self.root / self.relative_path


@dataclass(frozen=True)
class SplitPerformer:
    """A performer with more than one folder: on several drives, under several
    usernames, or both. ``relative_path`` is the folder they merge into."""

    relative_path: Path
    folders: tuple[PerformerFolder, ...]
    # Set when the folders were matched to one performer through the archive.
    user_id: int | None = None
    username: str | None = None

    def target_on(self, folder: PerformerFolder) -> PerformerFolder:
        """The merged folder on ``folder``'s drive: the copy already there, or a new one."""
        wanted = self.relative_path.as_posix().casefold()
        for existing in self.folders:
            if existing.root == folder.root and existing.relative_path.as_posix().casefold() == wanted:
                return existing
        return PerformerFolder(root=folder.root, relative_path=self.relative_path, drive=folder.drive)


@dataclass(frozen=True)
class Owner:
    """The performer a folder name belongs to."""

    user_id: int
    username: str


# Folder names (casefolded) to the performer each belongs to; a name left out
# belongs to no one, or to more than one.
OwnerLookup = Callable[[list[str]], dict[str, Owner]]


@dataclass(frozen=True)
class FileMove:
    source: Path
    target: Path
    size: int
    kind: MoveKind


@dataclass
class ConsolidationPlan:
    performer: SplitPerformer
    target: PerformerFolder | None
    folder_bytes: dict[Path, int] = field(default_factory=dict[Path, int])
    folder_files: dict[Path, int] = field(default_factory=dict[Path, int])
    moves: list[FileMove] = field(default_factory=list[FileMove])
    reason: str = ""
    # Per drive: usable free bytes (None when unreadable) and its reserve.
    folder_free: dict[Path, int | None] = field(default_factory=dict[Path, int | None])
    folder_reserve: dict[Path, int] = field(default_factory=dict[Path, int])
    # Per drive: bytes that would move there if it were the target.
    folder_needed: dict[Path, int] = field(default_factory=dict[Path, int])
    # Bytes the move adds to the target drive.
    needed: int = 0
    # The move fits only by using some of the target drive's reserve.
    into_reserve: bool = False
    # Refused because no drive (or the chosen one) has the free space at all.
    no_space: bool = False

    def of_kind(self, kind: MoveKind) -> list[FileMove]:
        return [move for move in self.moves if move.kind == kind]


@dataclass
class ConsolidationResult:
    moved: int = 0
    moved_bytes: int = 0
    duplicates: int = 0
    conflicts: list[str] = field(default_factory=list[str])
    skipped: int = 0
    failed: list[str] = field(default_factory=list[str])


def _usable_site_names(setup: DownloadPathSetup, site_name: str) -> list[str]:
    find_only = {name.casefold() for name in setup.get_find_only_site_directories(site_name)}
    names = [site_name, *setup.get_site_directory_aliases(site_name)]
    usable: list[str] = []
    for name in names:
        if name.casefold() not in find_only and name.casefold() not in {n.casefold() for n in usable}:
            usable.append(name)
    return usable


def _segment_matchers(template_part: str, site_names: Iterable[str]) -> list[re.Pattern[str]]:
    if "{site_name}" not in template_part:
        return [compile_segment_matcher(template_part, {})]
    return [
        re.compile(compile_segment_matcher(template_part, {"site_name": name}).pattern, re.IGNORECASE)
        for name in site_names
    ]


_USERNAME_TOKENS = ("user_username", "model_username")
_LETTER_TOKENS = ("first_letter", "first_username_letter")
_PLACEHOLDER_USERNAME = re.compile(r"u\d+")


class _FolderNames:
    """Reads the username from a performer folder's path, and renders the path
    under another username, using the download format's performer folder."""

    def __init__(self, template_parts: list[str], site_names: list[str]) -> None:
        self.parts = template_parts
        self.patterns = [self._pattern(part, site_names) for part in template_parts]

    @staticmethod
    def _pattern(part: str, site_names: list[str]) -> re.Pattern[str]:
        pieces: list[str] = []
        seen: set[str] = set()
        position = 0
        for match in re.finditer(r"\{([^}]+)\}", part):
            pieces.append(re.escape(part[position : match.start()]))
            token = match.group(1)
            if not token.isidentifier():
                pieces.append(r"[^/]+")
            elif token in seen:
                pieces.append(f"(?P={token})")
            else:
                seen.add(token)
                body = "|".join(re.escape(name) for name in site_names) if token == "site_name" else r"[^/]+"
                pieces.append(f"(?P<{token}>{body})")
            position = match.end()
        pieces.append(re.escape(part[position:]))
        return re.compile("^" + "".join(pieces) + "$", re.IGNORECASE)

    def username(self, relative: Path) -> str | None:
        if len(relative.parts) != len(self.parts):
            return None
        for pattern, segment in zip(self.patterns, relative.parts):
            match = pattern.fullmatch(segment)
            if match is None:
                return None
            found = match.groupdict()
            for token in _USERNAME_TOKENS:
                if found.get(token):
                    return found[token]
        return None

    def renamed(self, relative: Path, username: str) -> Path | None:
        """``relative`` with its username segments rendered for ``username``,
        as downloads would name the folder; None when it can't be."""
        from ultima_scraper_backend.job_system.drive_selection import _sanitize_segment

        if len(relative.parts) != len(self.parts) or not username:
            return None
        segments: list[str] = []
        for part, pattern, segment in zip(self.parts, self.patterns, relative.parts):
            match = pattern.fullmatch(segment)
            if match is None:
                return None
            values = match.groupdict()
            if not any(f"{{{token}}}" in part for token in (*_USERNAME_TOKENS, *_LETTER_TOKENS)):
                segments.append(segment)
                continue
            values.update({token: _sanitize_segment(username) for token in _USERNAME_TOKENS})
            values.update({token: _sanitize_segment(username[0].upper()) for token in _LETTER_TOKENS})
            try:
                segments.append(part.format(**values))
            except (KeyError, IndexError, ValueError):
                return None
        return Path(*segments)


class ScanCancelled(Exception):
    """A scan's checkpoint asked it to stop."""


def scan_roots(setup: DownloadPathSetup) -> list[tuple[Path, Drive]]:
    """The drive roots a scan reads, once each."""
    roots: dict[Path, Drive] = {}
    for drive_dir in flatten_drive_directories(setup):
        if not drive_dir.drive.scan_existing:
            continue
        root = prepare_drive_root_for_scan(drive_dir.path)
        if root is not None:
            roots.setdefault(root, drive_dir.drive)
    return list(roots.items())


def find_split_performers(
    setup: DownloadPathSetup,
    site_name: str,
    *,
    checkpoint: Callable[[Path, int], None] | None = None,
    owners: OwnerLookup | None = None,
) -> list[SplitPerformer]:
    """Performers, under the download format, with more than one folder.

    Folders with the same path on different drives are one performer. With
    ``owners``, so are folders whose usernames belong to the same performer;
    they merge into the folder named after its current username.

    ``checkpoint(root, roots_done)`` runs before every folder listing; it may
    block to pause the scan or raise ScanCancelled to stop it.
    """
    # Without a performer folder in the format, downloads use the legacy layout.
    root_format = get_performer_root_format(setup.directory_format) or _LEGACY_PERFORMER_ROOT
    template_parts = [part for part in root_format.parts if part and part != "."]
    site_names = _usable_site_names(setup, site_name)
    matchers = [_segment_matchers(part, site_names) for part in template_parts]
    listings: dict[Path, list[str]] = {}
    found: dict[str, list[PerformerFolder]] = {}
    for roots_done, (root, drive) in enumerate(scan_roots(setup)):

        def children(parent: Path, root: Path = root, roots_done: int = roots_done) -> list[str]:
            if checkpoint is not None:
                checkpoint(root, roots_done)
            return child_directories(parent, listings)

        relatives = [Path()]
        for part_matchers in matchers:
            relatives = [
                relative / child
                for relative in relatives
                for child in children(root / relative)
                if any(matcher.fullmatch(child) for matcher in part_matchers)
            ]
        for relative in relatives:
            found.setdefault(relative.as_posix().casefold(), []).append(
                PerformerFolder(root=root, relative_path=relative, drive=drive)
            )

    # Each path's folders, then every path of one performer together.
    groups: dict[object, list[str]] = {key: [key] for key in found}
    owner_of: dict[object, Owner] = {}
    names = _FolderNames(template_parts, site_names)
    if owners is not None:
        usernames = {key: names.username(found[key][0].relative_path) for key in found}
        known = owners(sorted({name.casefold() for name in usernames.values() if name}))
        groups = {}
        for key in sorted(found):
            owner = known.get((usernames[key] or "").casefold())
            # A placeholder (u<id>) is no name to merge under.
            if owner is None or _PLACEHOLDER_USERNAME.fullmatch(owner.username):
                groups[key] = [key]
                continue
            groups.setdefault(owner.user_id, []).append(key)
            owner_of[owner.user_id] = owner

    split: list[SplitPerformer] = []
    for group, keys in groups.items():
        folders = [folder for key in sorted(keys) for folder in found[key]]
        distinct: dict[object, PerformerFolder] = {}
        for folder in folders:
            distinct.setdefault(_identity(folder.path) or folder.path, folder)
        if len(distinct) < 2:
            continue
        owner = owner_of.get(group)
        relative_path = folders[0].relative_path
        if owner is not None and len(keys) > 1:
            current = next(
                (
                    folder.relative_path
                    for folder in folders
                    if (names.username(folder.relative_path) or "").casefold() == owner.username.casefold()
                ),
                None,
            )
            relative_path = current or names.renamed(relative_path, owner.username) or relative_path
        split.append(
            SplitPerformer(
                relative_path=relative_path,
                folders=tuple(distinct.values()),
                user_id=None if owner is None else owner.user_id,
                username=None if owner is None else owner.username,
            )
        )
    split.sort(key=lambda performer: performer.relative_path.as_posix().casefold())
    return split


def _list_files(folder: Path) -> list[tuple[Path, int, float]]:
    """(path inside the folder, size, mtime) of each finished file."""
    files: list[tuple[Path, int, float]] = []
    for directory, _, names in os.walk(folder):
        for name in names:
            if name.startswith(".") and name.endswith(".part"):
                continue
            path = Path(directory) / name
            try:
                stat_result = path.stat()
            except OSError:
                continue
            files.append((path.relative_to(folder), stat_result.st_size, stat_result.st_mtime))
    files.sort()
    return files


def _same_drive(path: Path, root: Path) -> bool:
    return path.is_relative_to(root)


def _classify_moves(
    performer: SplitPerformer,
    listed: dict[Path, list[tuple[Path, int, float]]],
    target: PerformerFolder,
    now: float,
) -> list[FileMove]:
    """What would happen to each file outside ``target`` if it were the target."""
    moves: list[FileMove] = []
    in_target = {relative: size for relative, size, _ in listed.get(target.path, [])}
    for folder in performer.folders:
        if folder.path == target.path:
            continue
        for relative, size, mtime in listed[folder.path]:
            source = folder.path / relative
            destination = target.path / relative
            if now - mtime < RECENT_SECONDS:
                kind: MoveKind = "recent"
            elif relative in in_target:
                kind = "duplicate" if in_target[relative] == size else "conflict"
            elif len(str(destination)) > PATH_LIMIT:
                kind = "too_long"
            else:
                kind = "move"
                in_target[relative] = size
            moves.append(FileMove(source=source, target=destination, size=size, kind=kind))
    return moves


def plan_consolidation(
    performer: SplitPerformer,
    *,
    target_root: Path | str | None = None,
    now: float | None = None,
) -> ConsolidationPlan:
    """Where a split performer's files would go, and what happens to each.

    The best drive keeps its reserve; when none can, the best one with the free
    space at all is used and the plan is marked ``into_reserve``. A drive whose
    space can't be read counts as roomy, as in drive selection. ``target_root``
    picks the drive instead; it must already hold the performer.

    Each drive's target is the merged folder there (see SplitPerformer.target_on):
    ``folder_bytes`` and ``folder_files`` are per folder path, the space figures
    per drive.
    """
    now = time.time() if now is None else now
    plan = ConsolidationPlan(performer=performer, target=None)
    targets: dict[Path, PerformerFolder] = {}
    for folder in performer.folders:
        targets.setdefault(folder.root, performer.target_on(folder))
    candidates = list(targets.values())
    if target_root is not None:
        candidates = [folder for folder in candidates if str(folder.root) == str(target_root)]
        if not candidates:
            plan.reason = f"{target_root} does not hold this performer"
            return plan
    listed = {folder.path: _list_files(folder.path) for folder in performer.folders}
    for folder in performer.folders:
        plan.folder_bytes[folder.path] = sum(size for _, size, _ in listed[folder.path])
        plan.folder_files[folder.path] = len(listed[folder.path])

    # Only files that would really move take space: duplicates, clashes and
    # files left behind (recent, paths too long) need none.
    moves_to: dict[Path, list[FileMove]] = {}
    for root, target in targets.items():
        plan.folder_free[root] = _usable_free(root)
        plan.folder_reserve[root] = max(target.drive.minimum_space, 0)
        moves_to[root] = _classify_moves(performer, listed, target, now)
        # A rename on the same drive takes no room.
        plan.folder_needed[root] = sum(
            move.size for move in moves_to[root] if move.kind == "move" and not _same_drive(move.source, root)
        )

    # (keeps its reserve, priority, bytes already there): the highest wins.
    best: tuple[tuple[bool, int, int], PerformerFolder] | None = None
    for folder in candidates:
        if prepare_drive_root_for_storage(folder.root) is None:
            if target_root is not None:
                plan.reason = f"{folder.root} is not available for storage"
            continue
        # Every folder on the drive counts: moving within it is a rename.
        here = sum(plan.folder_bytes[other.path] for other in performer.folders if other.root == folder.root)
        free = plan.folder_free[folder.root]
        # Moving nothing needs no room, even on a full drive.
        needed = plan.folder_needed[folder.root]
        if needed > 0 and free is not None and free < needed:
            plan.no_space = True
            if target_root is not None:
                plan.reason = f"{folder.root} has {free} bytes free; this needs {needed}"
            continue
        keeps_reserve = needed <= 0 or free is None or free - plan.folder_reserve[folder.root] >= needed
        key = (keeps_reserve, folder.drive.priority, here)
        if best is None or key > best[0]:
            best = (key, folder)
    if best is None:
        plan.reason = plan.reason or "No drive holding this performer has the free space for what would move"
        return plan
    plan.no_space = False
    target = plan.target = best[1]
    plan.needed = plan.folder_needed[target.root]
    plan.into_reserve = not best[0][0]
    plan.moves = moves_to[target.root]
    return plan


def _another_link(source: Path, target: Path) -> bool:
    """Whether ``source`` is a hardlink of ``target`` under another name, which
    can go, rather than the same file seen through two mounts or a symlink.
    Downloads hardlink a copy saved under the performer's other username."""
    if source.stat().st_nlink < 2:
        return False
    return not (
        source.name == target.name and _identity(source.parent) == _identity(target.parent)
    )


def _move_file(source: Path, target: Path) -> MoveKind:
    """Move one file, rechecking the target first; returns what was done."""
    size = source.stat().st_size
    try:
        existing = target.stat().st_size
    except FileNotFoundError:
        existing = None
    if existing is not None:
        if existing != size:
            return "conflict"
        if _identity(source) == _identity(target) and not _another_link(source, target):
            return "same_file"
        source.unlink()
        return "duplicate"
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.rename(source, target)
        return "move"
    except OSError as exc:
        if exc.errno != errno.EXDEV:
            raise
    # Another drive: copy under a temporary name, so a half-copied file is
    # never mistaken for a finished one.
    part = target.with_name(f".{target.name}{_PART_SUFFIX}")
    try:
        shutil.copy2(source, part)
        os.replace(part, target)
    except BaseException:
        part.unlink(missing_ok=True)
        raise
    source.unlink()
    return "move"


def _prune_empty(folder: Path) -> None:
    for directory, _, _ in sorted(os.walk(folder), key=lambda entry: len(entry[0]), reverse=True):
        try:
            os.rmdir(directory)
        except OSError:
            continue


def _prune_empty_parents(folder: PerformerFolder) -> None:
    """Remove the folders above a removed performer folder that it leaves empty,
    such as its letter folder, up to but not including the site folder."""
    if len(folder.relative_path.parts) < 2:
        return
    stop = folder.root / folder.relative_path.parts[0]
    parent = folder.path.parent
    while parent != stop:
        try:
            os.rmdir(parent)
        except OSError:
            return
        parent = parent.parent


PathUpdater = Callable[[list[tuple[str, str]]], None]


_OWNER_BATCH = 5000


def owners_from_rows(rows: Iterable[tuple[str, int, str]]) -> dict[str, Owner]:
    """(folder name, user id, current username) claims to each name's owner; a
    name claimed by more than one performer has none."""
    claims: dict[str, dict[int, str]] = {}
    for name, user_id, username in rows:
        claims.setdefault(name.casefold(), {})[user_id] = username
    return {
        name: Owner(user_id=user_id, username=username)
        for name, claimants in claims.items()
        if len(claimants) == 1
        for user_id, username in claimants.items()
    }


def archive_owner_lookup(site_name: str) -> OwnerLookup:
    """Folder names to performers, from the site's current usernames and aliases."""

    def lookup(names: list[str]) -> dict[str, Owner]:
        from sqlalchemy import text

        from ultima_scraper_backend.database.factory import MultiSiteDatabaseManager

        rows: list[tuple[str, int, str]] = []
        try:
            site_db = MultiSiteDatabaseManager().get_or_create_manager(site_name.lower())
            with site_db.get_session() as session:
                for start in range(0, len(names), _OWNER_BATCH):
                    batch = names[start : start + _OWNER_BATCH]
                    rows.extend(
                        (row[0], row[1], row[2])
                        for row in session.connection().execute(
                            text(
                                "SELECT lower(u.username), u.id, u.username FROM users AS u "
                                "WHERE lower(u.username) = ANY(:names) AND u.performer IS TRUE "
                                "UNION SELECT lower(a.username), u.id, u.username FROM user_aliases AS a "
                                "JOIN users AS u ON u.id = a.user_id "
                                "WHERE lower(a.username) = ANY(:names) AND u.performer IS TRUE"
                            ),
                            {"names": batch},
                        )
                    )
        except Exception:
            # Folders on several drives are still found without the archive.
            logger.warning("Could not match %s folder names to performers", site_name, exc_info=True)
            return {}
        return owners_from_rows(rows)

    return lookup


def database_path_updater(site_name: str) -> PathUpdater:
    """Point the site's file path rows from each moved file's old path to its new one."""

    def update(pairs: list[tuple[str, str]]) -> None:
        from sqlalchemy import text

        from ultima_scraper_backend.database.factory import MultiSiteDatabaseManager

        rows = [{"old": old, "new": new} for old, new in pairs]
        site_db = MultiSiteDatabaseManager().get_or_create_manager(site_name.lower())
        with site_db.get_session() as session:
            # A media row may already point at the kept copy of a duplicate.
            session.connection().execute(
                text(
                    "DELETE FROM filepaths AS f WHERE f.filepath = :old AND EXISTS "
                    "(SELECT 1 FROM filepaths AS n WHERE n.media_id = f.media_id AND n.filepath = :new)"
                ),
                rows,
            )
            session.connection().execute(text("UPDATE filepaths SET filepath = :new WHERE filepath = :old"), rows)
            session.commit()

    return update


def execute_consolidation(
    plan: ConsolidationPlan,
    update_paths: PathUpdater,
    *,
    batch_size: int = 200,
    workers: int = MOVE_WORKERS,
    on_progress: Callable[[ConsolidationResult], None] | None = None,
) -> ConsolidationResult:
    """Carry out a plan, ``workers`` files at a time; files that changed since it
    was made are rechecked. Moves to the same path run in order on one worker,
    and a full drive stops new moves from starting."""
    result = ConsolidationResult()
    if plan.target is None:
        return result
    lock = threading.Lock()
    full = threading.Event()
    pending: list[tuple[str, str]] = []

    def flush() -> None:
        if pending:
            update_paths(list(pending))
            pending.clear()

    by_target: dict[Path, list[FileMove]] = {}
    for move in plan.moves:
        if move.kind in {"recent", "too_long"}:
            result.skipped += 1
        elif move.kind == "conflict":
            result.conflicts.append(str(move.source))
        else:
            by_target.setdefault(move.target, []).append(move)

    def record(move: FileMove, done: MoveKind) -> None:
        with lock:
            if done == "conflict":
                result.conflicts.append(str(move.source))
                return
            if done == "same_file":
                result.skipped += 1
                return
            pending.append((str(move.source), str(move.target)))
            if done == "duplicate":
                result.duplicates += 1
            else:
                result.moved += 1
                result.moved_bytes += move.size
            if len(pending) >= batch_size:
                flush()
            if on_progress is not None:
                on_progress(result)

    def carry_out(moves: list[FileMove]) -> None:
        for move in moves:
            if full.is_set():
                return
            try:
                done = _move_file(move.source, move.target)
            except FileNotFoundError:
                with lock:
                    result.skipped += 1
                continue
            except OSError as exc:
                logger.warning("Could not move %s to %s: %s", move.source, move.target, exc)
                with lock:
                    result.failed.append(f"{move.source}: {exc}")
                if exc.errno == errno.ENOSPC:
                    full.set()
                continue
            record(move, done)

    try:
        with ThreadPoolExecutor(max_workers=max(1, workers), thread_name_prefix="consolidate") as pool:
            for future in [pool.submit(carry_out, moves) for moves in by_target.values()]:
                future.result()
    finally:
        # Every file that did move has its database path updated, even after an error.
        with lock:
            flush()
    for folder in plan.performer.folders:
        if folder.path != plan.target.path:
            _prune_empty(folder.path)
            if not folder.path.exists():
                _prune_empty_parents(folder)
    if on_progress is not None:
        on_progress(result)
    return result
