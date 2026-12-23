"""The metadata uploaded beside an upload's media: what each file belongs to.

``metadata.json`` (and, when asked, ``metadata.db``) goes into part 1's
folder once every part has finished, so each file's final part and path are
known. It covers this upload's media only: each media row says which part
holds the file and where, and the posts, messages, mass messages and stories
linked to those media carry their price and dates, and posts their text;
message text is left out as private correspondence. Each media also keeps
its original file name and size, from before any re-encode. A media in a post
and a message is listed under both. Who received a message is left out,
since that is the downloading account; messages say only whether the
performer sent them.

Blocking: call from a thread.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import select

from . import store
from .estimate import media_type_for, site_session

JSON_NAME = "metadata.json"
SQLITE_NAME = "metadata.db"
FORMAT_VERSION = 1
_CHUNK = 5000


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return (value if value.tzinfo else value.replace(tzinfo=UTC)).isoformat()
    return str(value)


def _price(value: Any) -> float | None:
    return None if value is None else float(value)


def _chunks(values: list[int]) -> Iterable[list[int]]:
    for offset in range(0, len(values), _CHUNK):
        yield values[offset : offset + _CHUNK]


def options(upload_options: dict[str, Any] | None) -> dict[str, bool]:
    """The upload's metadata choice; uploads made before it have none."""
    raw = (upload_options or {}).get("metadata") or {}
    return {"enabled": bool(raw.get("enabled")), "sqlite": bool(raw.get("enabled") and raw.get("sqlite"))}


def _relative(path: str | None, root: str | None) -> str | None:
    if not path:
        return path
    if root and path.startswith(root.rstrip("/") + "/"):
        return path[len(root.rstrip("/")) + 1 :]
    return path


def _site_rows(session: Any, media_ids: list[int], performer_id: int) -> tuple[dict[int, Any], dict[str, dict[int, dict[str, Any]]]]:
    from ultima_scraper_db_archive import (
        ContentMediaAssoModel as Asso,
    )
    from ultima_scraper_db_archive import (
        MassMessageModel,
        MediaModel,
        MessageModel,
        PostModel,
        StoryModel,
    )

    media: dict[int, Any] = {}
    content: dict[str, dict[int, dict[str, Any]]] = {"posts": {}, "messages": {}, "mass_messages": {}, "stories": {}}
    links: list[tuple[str, int, int]] = []
    for chunk in _chunks(media_ids):
        for row in session.execute(
            select(MediaModel.id, MediaModel.category, MediaModel.duration, MediaModel.created_at).where(
                MediaModel.id.in_(chunk)
            )
        ).all():
            media[int(row[0])] = row
        for story_id, post_id, message_id, mass_id, media_id in session.execute(
            select(Asso.story_id, Asso.post_id, Asso.message_id, Asso.mass_message_id, Asso.media_id).where(
                Asso.media_id.in_(chunk)
            )
        ).all():
            for kind, content_id in (
                ("posts", post_id), ("messages", message_id), ("mass_messages", mass_id), ("stories", story_id)
            ):
                if content_id is not None:
                    links.append((kind, int(content_id), int(media_id)))

    wanted: dict[str, set[int]] = {kind: set() for kind in content}
    for kind, content_id, _ in links:
        wanted[kind].add(content_id)
    queries = {
        "posts": (PostModel, lambda r: {
            "text": r.text, "price": _price(r.price), "paid": bool(r.paid), "archived": bool(r.archived),
            "deleted": bool(r.deleted), "expires_at": _iso(r.expires_at),
        }),
        # Message text stays out: it is private correspondence.
        "messages": (MessageModel, lambda r: {
            "price": _price(r.price), "paid": bool(r.paid), "deleted": bool(r.deleted),
            "from_performer": r.user_id == performer_id, "mass_message_id": r.queue_id, "expires_at": _iso(r.expires_at),
        }),
        "mass_messages": (MassMessageModel, lambda r: {
            "price": _price(r.price), "expires_at": _iso(r.expires_at),
        }),
        "stories": (StoryModel, lambda r: {"expires_at": _iso(r.expires_at)}),
    }
    for kind, (model, fields) in queries.items():
        for chunk in _chunks(sorted(wanted[kind])):
            for row in session.execute(select(model).where(model.id.in_(chunk))).scalars():
                content[kind][int(row.id)] = {"id": int(row.id), "created_at": _iso(row.created_at), **fields(row), "media": []}
    for kind, content_id, media_id in links:
        entry = content[kind].get(content_id)
        if entry is not None and media_id not in entry["media"]:
            entry["media"].append(media_id)
    return media, content


def build_export(upload_id: int) -> dict[str, Any]:
    """The metadata of an upload's media. Raises LookupError when it is gone."""
    source = store.export_source(upload_id)
    if source is None:
        raise LookupError(f"Upload {upload_id} not found")
    # One row per media; a media is in the upload once (unique per upload).
    files = {f["media_id"]: f for f in source["files"]}
    media_ids = sorted(files)
    with site_session(source["site"]) as session:
        media_rows, content = _site_rows(session, media_ids, int(source["user_id"]))

    media = []
    for media_id in media_ids:
        f = files[media_id]
        row = media_rows.get(media_id)
        media.append({
            "id": media_id,
            "type": media_type_for(row.category) if row is not None else f["media_type"],
            "created_at": _iso(row.created_at) if row is not None else None,
            "duration": (float(row.duration) if row is not None and row.duration is not None else None),
            "size": f["size"],
            # The file as the archive holds it, before any re-encode or rename.
            "original_name": Path(f["local_path"]).name if f.get("local_path") else None,
            "original_size": f.get("source_bytes"),
            "content_type": f["content_type"],
            "content_value": f["content_value"],
            "part": f["part"],
            "path": _relative(f["remote_path"], f["remote_root"]),
            "uploaded": f["uploaded"],
            "encoded": f["encoded"],
        })

    def ordered(kind: str) -> list[dict[str, Any]]:
        return sorted(content[kind].values(), key=lambda c: (c["created_at"] or "", c["id"]))

    return {
        "format": "ultimascraper-upload-metadata",
        "version": FORMAT_VERSION,
        "generated_at": datetime.now(UTC).isoformat(),
        "performer": {"site": source["site"], "id": source["user_id"], "username": source["username"]},
        "upload": {
            "host": source["provider"],
            "created_at": source["created_at"],
            "parts": [{"part": p["part"], "share_link": p["share_link"]} for p in source["parts"]],
        },
        "posts": ordered("posts"),
        "messages": ordered("messages"),
        "mass_messages": ordered("mass_messages"),
        "stories": ordered("stories"),
        "media": media,
    }


def write_json(export: dict[str, Any], path: Path) -> Path:
    path.write_text(json.dumps(export, ensure_ascii=False, indent=1), encoding="utf-8")
    return path


_SCHEMA = """
CREATE TABLE info (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE parts (part INTEGER PRIMARY KEY, share_link TEXT);
CREATE TABLE content (
    kind TEXT NOT NULL, id INTEGER NOT NULL, created_at TEXT, text TEXT, price REAL,
    paid INTEGER, archived INTEGER, deleted INTEGER, expires_at TEXT, from_performer INTEGER,
    mass_message_id INTEGER, PRIMARY KEY (kind, id)
);
CREATE TABLE media (
    id INTEGER PRIMARY KEY, type TEXT, created_at TEXT, duration REAL, size INTEGER,
    content_type TEXT, content_value TEXT, part INTEGER, path TEXT, uploaded INTEGER, encoded INTEGER,
    original_name TEXT, original_size INTEGER
);
CREATE TABLE content_media (kind TEXT NOT NULL, content_id INTEGER NOT NULL, media_id INTEGER NOT NULL,
    PRIMARY KEY (kind, content_id, media_id));
CREATE INDEX content_media_by_media ON content_media (media_id);
"""


def write_sqlite(export: dict[str, Any], path: Path) -> Path:
    path.unlink(missing_ok=True)
    with sqlite3.connect(path) as db:
        db.executescript(_SCHEMA)
        performer = export["performer"]
        db.executemany("INSERT INTO info VALUES (?, ?)", [
            ("format", export["format"]), ("version", str(export["version"])),
            ("generated_at", export["generated_at"]), ("site", performer["site"]),
            ("user_id", str(performer["id"])), ("username", performer["username"]),
            ("host", export["upload"]["host"]),
        ])
        db.executemany("INSERT INTO parts VALUES (?, ?)", [(p["part"], p["share_link"]) for p in export["upload"]["parts"]])
        for kind in ("posts", "messages", "mass_messages", "stories"):
            for c in export[kind]:
                db.execute(
                    "INSERT INTO content VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (kind, c["id"], c["created_at"], c.get("text"), c.get("price"), c.get("paid"),
                     c.get("archived"), c.get("deleted"), c.get("expires_at"), c.get("from_performer"),
                     c.get("mass_message_id")),
                )
                db.executemany("INSERT INTO content_media VALUES (?, ?, ?)", [(kind, c["id"], m) for m in c["media"]])
        db.executemany(
            "INSERT INTO media VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [(m["id"], m["type"], m["created_at"], m["duration"], m["size"], m["content_type"],
              m["content_value"], m["part"], m["path"], m["uploaded"], m["encoded"],
              m["original_name"], m["original_size"]) for m in export["media"]],
        )
    return path


def write_files(export: dict[str, Any], directory: Path, *, sqlite: bool) -> list[Path]:
    directory.mkdir(parents=True, exist_ok=True)
    written = [write_json(export, directory / JSON_NAME)]
    if sqlite:
        written.append(write_sqlite(export, directory / SQLITE_NAME))
    return written
