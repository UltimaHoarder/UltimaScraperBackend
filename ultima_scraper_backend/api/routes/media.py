"""Media database routes for USDBM."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import json
import logging
import mimetypes
import os
import re
import socket
import tempfile
import time
from collections import OrderedDict
from collections.abc import AsyncGenerator, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any, Literal, SupportsInt, cast
from urllib.parse import urlparse

import aiohttp
from aiohttp.abc import ResolveResult
from aiohttp_socks import ProxyConnector
from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel
from sqlalchemy import ColumnElement, and_, func, or_
from sqlalchemy.orm import selectinload
from sqlmodel import Session, select
from ultima_scraper_api.apis.onlyfans.classes.only_drm import DRMMedia
from ultima_scraper_api.apis.onlyfans.urls import APIRoutes
from ultima_scraper_api.helpers.url_diagnostics import (
    decode_cloudfront_policy,
    diagnose_url,
)
from ultima_scraper_db_archive import (
    ContentMediaAssoModel,
    ContentMentionModel,
    FilePathModel,
    MassMessageModel,
    MediaModel,
    MessageModel,
    PostModel,
    UserAliasModel,
    UserAuthModel,
    UserModel,
)
from ultima_scraper_db_archive.databases.ultima_archive.schemas.templates.postgres_site import (
    MediaUrlModel,
)

from ...config import UltimaScraperCollectionConfig
from ...database.base_manager import BaseDatabaseManager
from ...database.factory import MultiSiteDatabaseManager
from ...database.file_checks import load_file_check, save_file_check
from ...database.write_queue import DatabaseWriteClient
from ...helpers.media_integrity import FileCheck, FileStatus, check_video
from ...job_system.subscription_validation import get_subscribed_auths
from ...manager import AccountRequestContext, BackendManager
from ...models.backend import BackendInstance
from ...security import validate_outbound_url
from ..dependencies import get_backend_instance, get_backend_manager, get_config
from .files import (
    candidate_content_values,
    candidate_filenames,
    find_performer_media_file,
    resolve_all_content_info,
    resolve_media_path,
)

logger = logging.getLogger(__name__)


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except (TypeError, ValueError):
        return default


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        return float(raw)
    except (TypeError, ValueError):
        return default


_THUMBNAIL_GENERATION_LIMIT = max(1, _env_int("USR_THUMBNAIL_GENERATION_LIMIT", 3))
_MEDIA_RENAME_SEARCH_TIMEOUT_SECONDS = max(
    1, _env_int("USR_MEDIA_RENAME_SEARCH_TIMEOUT_SECONDS", 5)
)
_REMOTE_THUMBNAIL_PROBE_TIMEOUT_SECONDS = max(
    0.5, _env_float("USR_REMOTE_THUMBNAIL_PROBE_TIMEOUT_SECONDS", 3.0)
)
_REMOTE_THUMBNAIL_RESOLUTION_LIMIT = max(
    1, _env_int("USR_REMOTE_THUMBNAIL_RESOLUTION_LIMIT", 3)
)
_REMOTE_THUMBNAIL_FAILURE_TTL_SECONDS = max(
    1, _env_int("USR_REMOTE_THUMBNAIL_FAILURE_TTL_SECONDS", 60)
)
_REMOTE_THUMBNAIL_JOB_LIMIT = max(1, _env_int("USR_REMOTE_THUMBNAIL_JOB_LIMIT", 100))
_REMOTE_THUMBNAIL_FAILURE_CACHE_MAX_ENTRIES = max(
    0, _env_int("USR_REMOTE_THUMBNAIL_FAILURE_CACHE_MAX_ENTRIES", 1000)
)
_thumbnail_generation_slots = asyncio.Semaphore(_THUMBNAIL_GENERATION_LIMIT)
_remote_thumbnail_resolution_slots = asyncio.Semaphore(
    _REMOTE_THUMBNAIL_RESOLUTION_LIMIT
)
_remote_thumbnail_jobs: dict[str, asyncio.Task[None]] = {}
_remote_thumbnail_failures: OrderedDict[str, float] = OrderedDict()


def _prune_remote_thumbnail_failures(now: float) -> None:
    """Expire and cap negative thumbnail lookups."""
    if not _REMOTE_THUMBNAIL_FAILURE_CACHE_MAX_ENTRIES:
        _remote_thumbnail_failures.clear()
        return

    expired = [
        key
        for key, expires_at in _remote_thumbnail_failures.items()
        if expires_at <= now
    ]
    for key in expired:
        _remote_thumbnail_failures.pop(key, None)
    while len(_remote_thumbnail_failures) > _REMOTE_THUMBNAIL_FAILURE_CACHE_MAX_ENTRIES:
        _remote_thumbnail_failures.popitem(last=False)


def _remember_remote_thumbnail_failure(job_key: str) -> None:
    now = time.monotonic()
    _prune_remote_thumbnail_failures(now)
    if not _REMOTE_THUMBNAIL_FAILURE_CACHE_MAX_ENTRIES:
        return
    _remote_thumbnail_failures.pop(job_key, None)
    _remote_thumbnail_failures[job_key] = now + _REMOTE_THUMBNAIL_FAILURE_TTL_SECONDS
    _prune_remote_thumbnail_failures(now)


_ASSOCIATED_CONTENT_CACHE_TTL_SECONDS = 30 * 24 * 60 * 60
_ASSOCIATED_CONTENT_CACHE_PREFIX = "ultimascraper:associated-content:v2"

router = APIRouter(
    prefix="/media", tags=["media"], responses={404: {"description": "Not found"}}
)


class MediaIDs(BaseModel):
    media_ids: list[int]


class ContentIDs(BaseModel):
    content_ids: list[int]


class MediaResponse(BaseModel):
    id: int
    user_id: int
    url: str | None = None
    size: int = 0
    drm: bool = False
    category: str | None = None
    preview: bool = False
    downloaded: bool = False
    created_at: str | None = None


class AssociatedContentResponse(BaseModel):
    id: int
    user_id: int
    text: str | None = None


class AssociatedMentionResponse(BaseModel):
    content_id: int
    content_type: str
    mentioned_user_id: int | None = None
    raw_mention: str | None = None
    normalized_mention: str
    mention_kind: str = "platform_tag"


class FilenameLookupResponse(BaseModel):
    media: list[MediaResponse]
    posts: list[AssociatedContentResponse] = []
    messages: list[AssociatedContentResponse] = []
    mass_messages: list[AssociatedContentResponse] = []
    mentions: list[AssociatedMentionResponse] = []


def _associated_content_cache_key(
    site_name: str, lookup_kind: str, lookup_value: str | int
) -> str:
    """Build a Redis-safe key without exposing filenames or local paths."""
    if lookup_kind == "media":
        return f"{_ASSOCIATED_CONTENT_CACHE_PREFIX}:{site_name}:media:{lookup_value}"
    digest = hashlib.sha256(str(lookup_value).encode()).hexdigest()
    return f"{_ASSOCIATED_CONTENT_CACHE_PREFIX}:{site_name}:{lookup_kind}:{digest}"


async def _get_cached_associated_content(
    backend_instance: BackendInstance, cache_key: str
) -> FilenameLookupResponse | None:
    """Return a cached response, treating Redis as an optional optimization."""
    redis = backend_instance.redis
    if redis is None:
        return None
    try:
        raw = await redis.get(cache_key)
        if not raw:
            return None
        if isinstance(raw, bytes):
            raw = raw.decode()
        return FilenameLookupResponse.model_validate(json.loads(raw))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        logger.warning(
            "Ignoring invalid associated-content cache entry %s: %s", cache_key, exc
        )
    except Exception as exc:
        logger.debug("Associated-content cache read failed: %s", exc, exc_info=True)
    return None


async def _cache_associated_content(
    backend_instance: BackendInstance,
    cache_key: str,
    response: FilenameLookupResponse,
) -> None:
    """Best-effort cache write; archive lookups remain available without Redis."""
    redis = backend_instance.redis
    if redis is None:
        return
    try:
        await redis.set(
            cache_key,
            response.model_dump_json(),
            ex=_ASSOCIATED_CONTENT_CACHE_TTL_SECONDS,
        )
    except Exception as exc:
        logger.debug("Associated-content cache write failed: %s", exc, exc_info=True)


def _serialize_media(media: MediaModel) -> MediaResponse:
    created_at = getattr(media, "created_at", None)
    return MediaResponse(
        id=media.id,
        user_id=media.user_id,
        url=media.url,
        size=media.size or 0,
        drm=bool(getattr(media, "drm", False)),
        category=getattr(media, "category", None),
        preview=bool(getattr(media, "preview", False)),
        downloaded=bool(getattr(media, "downloaded", False)),
        created_at=created_at.isoformat() if created_at else None,
    )


def _normalized_site(site_name: str) -> str:
    site = site_name.strip().lower()
    if not site:
        raise HTTPException(status_code=400, detail="Site name is required")
    return site


def _associated_content_for_media_ids(
    session: Session, media_ids: set[int]
) -> FilenameLookupResponse:
    media = session.exec(
        select(MediaModel).where(MediaModel.id.in_(sorted(media_ids)))
    ).all()
    associations = session.exec(
        select(ContentMediaAssoModel).where(
            ContentMediaAssoModel.media_id.in_(sorted(media_ids))
        )
    ).all()

    post_ids = {
        association.post_id for association in associations if association.post_id
    }
    message_ids = {
        association.message_id for association in associations if association.message_id
    }
    mass_message_ids = {
        association.mass_message_id
        for association in associations
        if association.mass_message_id
    }

    content_ids_by_type = {
        "post": post_ids,
        "message": message_ids,
        "mass_message": mass_message_ids,
    }
    content_type_by_id = {
        (content_type, int(content_id))
        for content_type, ids in content_ids_by_type.items()
        for content_id in ids
    }
    mention_conditions: list[ColumnElement[bool]] = []
    if post_ids:
        mention_conditions.append(ContentMentionModel.post_id.in_(post_ids))
    if message_ids:
        mention_conditions.append(ContentMentionModel.message_id.in_(message_ids))
    if mass_message_ids:
        mention_conditions.append(
            ContentMentionModel.mass_message_id.in_(mass_message_ids)
        )
    mention_rows = (
        session.exec(select(ContentMentionModel).where(or_(*mention_conditions))).all()
        if mention_conditions
        else ()
    )

    posts = (
        session.exec(select(PostModel).where(PostModel.id.in_(post_ids))).all()
        if post_ids
        else ()
    )
    messages = (
        session.exec(select(MessageModel).where(MessageModel.id.in_(message_ids))).all()
        if message_ids
        else ()
    )
    mass_messages = (
        session.exec(
            select(MassMessageModel).where(MassMessageModel.id.in_(mass_message_ids))
        ).all()
        if mass_message_ids
        else ()
    )

    return FilenameLookupResponse(
        media=[_serialize_media(item) for item in media],
        posts=[
            AssociatedContentResponse(id=item.id, user_id=item.user_id, text=item.text)
            for item in posts
        ],
        messages=[
            AssociatedContentResponse(id=item.id, user_id=item.user_id, text=item.text)
            for item in messages
        ],
        mass_messages=[
            AssociatedContentResponse(id=item.id, user_id=item.user_id, text=item.text)
            for item in mass_messages
        ],
        mentions=[
            AssociatedMentionResponse(
                content_id=content_id,
                content_type=content_type,
                mentioned_user_id=(
                    int(item.mentioned_user_id)
                    if item.mentioned_user_id is not None
                    else None
                ),
                raw_mention=item.raw_mention,
                normalized_mention=item.normalized_mention,
                mention_kind=item.mention_kind,
            )
            for item in mention_rows
            for content_type, content_id in (
                [("post", item.post_id)]
                if item.post_id is not None
                else (
                    [("message", item.message_id)]
                    if item.message_id is not None
                    else [("mass_message", item.mass_message_id)]
                )
            )
            if content_id is not None
            and (content_type, content_id) in content_type_by_id
        ],
    )


def _content_field(content_type: str) -> str:
    content = content_type.strip().lower()
    mapping = {
        "stories": "story_id",
        "story": "story_id",
        "posts": "post_id",
        "post": "post_id",
        "messages": "message_id",
        "message": "message_id",
        "mass_messages": "mass_message_id",
        "mass_message": "mass_message_id",
        "mass-messages": "mass_message_id",
    }
    field = mapping.get(content)
    if not field:
        raise HTTPException(status_code=400, detail="Unsupported content type")
    return field


def _validate_ids(values: Iterable[int], label: str, max_size: int = 500) -> list[int]:
    ids = list(values)
    if not ids:
        raise HTTPException(status_code=400, detail=f"{label} cannot be empty")
    if len(ids) > max_size:
        raise HTTPException(
            status_code=400,
            detail=f"{label} exceeds maximum of {max_size} items",
        )
    return ids


@dataclass(frozen=True)
class _RemoteStreamCandidate:
    url: str
    auth_id: int | None = None
    custom_cookies: str = ""


@dataclass(frozen=True)
class _RemoteRequestContext:
    cookie_header: str = ""
    authorization: str = ""
    user_agent: str = ""
    proxy_url: str | None = None


@dataclass(frozen=True)
class _MediaResolutionContext:
    """Detached media data needed after the database session is released."""

    media: Any
    username: str | None
    aliases: tuple[str, ...]
    usernames: tuple[str, ...]
    content_entries: tuple[tuple[str, int | None], ...]
    primary_content: tuple[str | None, int | None]


def _coerce_int(value: object) -> int | None:
    if not isinstance(value, str | bytes | SupportsInt):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _is_expired_datetime(value: object) -> bool:
    if not isinstance(value, datetime):
        return False
    if value.tzinfo is None:
        return value < datetime.now(UTC).replace(tzinfo=None)
    return value < datetime.now(value.tzinfo)


def _is_url_usable(url: object) -> bool:
    if not isinstance(url, str) or not url.strip():
        return False

    diagnostics = diagnose_url(url)
    if diagnostics.error:
        logger.debug(
            "URL diagnostics failed for media stream candidate: %s", diagnostics.error
        )
        return True

    return not bool(diagnostics.policy and diagnostics.policy.is_expired)


def _is_media_url_record_usable(record: object) -> bool:
    url = getattr(record, "url", None)
    if not _is_url_usable(url):
        return False

    is_expired = getattr(record, "is_expired", None)
    if callable(is_expired):
        try:
            if bool(is_expired()):
                return False
        except Exception:
            logger.debug("Media URL expiry check raised unexpectedly", exc_info=True)

    return not _is_expired_datetime(getattr(record, "expires_at", None))


def _preferred_media_auth_id(media: object) -> int | None:
    for record in getattr(media, "media_urls", []) or []:
        auth_id = _coerce_int(getattr(record, "auth_id", None))
        if auth_id is not None:
            return auth_id
    return None


def iter_remote_stream_candidates(media: object) -> list[_RemoteStreamCandidate]:
    candidates: list[_RemoteStreamCandidate] = []
    seen_urls: set[str] = set()
    preferred_auth_id = _preferred_media_auth_id(media)

    def _append_candidate(candidate: _RemoteStreamCandidate | None) -> None:
        if candidate is None:
            return
        normalized_url = candidate.url.strip()
        if normalized_url in seen_urls:
            return
        seen_urls.add(normalized_url)
        candidates.append(
            _RemoteStreamCandidate(
                url=normalized_url,
                auth_id=candidate.auth_id,
                custom_cookies=candidate.custom_cookies,
            )
        )

    media_url = getattr(media, "url", None)
    if _is_url_usable(media_url):
        _append_candidate(
            _RemoteStreamCandidate(
                url=str(media_url).strip(),
                auth_id=preferred_auth_id,
            )
        )

    for record in getattr(media, "media_urls", []) or []:
        if not _is_media_url_record_usable(record):
            continue
        record_url = getattr(record, "url", None)
        if not isinstance(record_url, str):
            continue
        _append_candidate(
            _RemoteStreamCandidate(
                url=record_url,
                auth_id=_coerce_int(getattr(record, "auth_id", None)),
            )
        )

    return candidates


def _primary_content_info(session: Session, media_id: int) -> tuple[str | None, int | None]:
    for content_type, content_id in resolve_all_content_info(session, media_id):
        if content_id is not None:
            return content_type, content_id
    return None, None


def _is_drm_policy_usable(policy: object) -> bool:
    if not isinstance(policy, str) or not policy.strip():
        return False
    try:
        return not decode_cloudfront_policy(policy).is_expired
    except Exception:
        logger.debug("Failed to decode DRM policy", exc_info=True)
        return True


def _select_drm_stream_candidate(
    drm_media: DRMMedia,
    media_category: object,
) -> _RemoteStreamCandidate | None:
    if not _is_drm_policy_usable(drm_media.policy):
        return None

    normalized_category = str(media_category or "").strip().lower()
    preferred_urls = (
        [drm_media.audio_url, drm_media.video_url]
        if normalized_category in {"audio", "audios"}
        else [drm_media.video_url, drm_media.audio_url]
    )
    for candidate_url in preferred_urls:
        if _is_url_usable(candidate_url):
            return _RemoteStreamCandidate(
                url=str(candidate_url).strip(),
                custom_cookies=drm_media.get_cookies(),
            )
    return None


async def _resolve_drm_stream_candidate(
    session: Session | None,
    media: MediaModel,
    site: str,
    backend_manager: BackendManager,
    *,
    primary_content: tuple[str | None, int | None] | None = None,
    allow_api_login: bool = True,
) -> _RemoteStreamCandidate | None:
    drm_manifest = getattr(media, "drm_manifest", None)
    if drm_manifest is None:
        return None

    dash_manifest = getattr(drm_manifest, "dash_manifest", None)
    dash_key_pair_id = getattr(drm_manifest, "dash_key_pair_id", None)
    dash_policy = getattr(drm_manifest, "dash_policy", None)
    dash_signature = getattr(drm_manifest, "dash_signature", None)
    if not all((dash_manifest, dash_key_pair_id, dash_policy, dash_signature)):
        return None

    if primary_content is None:
        assert session is not None, "looking up the primary content needs a session"
        primary_content = _primary_content_info(session, media.id)
    content_type, content_id = primary_content
    if content_id is None:
        return None

    drm_media = DRMMedia(
        media_id=media.id,
        manifest_url=str(dash_manifest),
        key_pair_id=str(dash_key_pair_id),
        policy=str(dash_policy),
        signature=str(dash_signature),
        content_id=content_id,
        video_url=getattr(drm_manifest, "video_url", None),
        audio_url=getattr(drm_manifest, "audio_url", None),
        video_size=getattr(drm_manifest, "video_size", None),
        audio_size=getattr(drm_manifest, "audio_size", None),
        content_type=content_type,
    )

    candidate = _select_drm_stream_candidate(
        drm_media, getattr(media, "category", None)
    )
    if candidate is not None:
        return candidate

    if not allow_api_login:
        return None

    if not _is_drm_policy_usable(drm_media.policy):
        return None

    auth_id = _preferred_media_auth_id(media)
    auth = await backend_manager.get_authed_session(site, auth_id)
    only_drm = getattr(auth, "drm", None) if auth is not None else None
    if only_drm is None:
        return None

    try:
        video_url, audio_url, _ = await only_drm.resolve_drm(drm_media)
    except Exception:
        logger.exception("Failed to resolve DRM stream URLs for media %d", media.id)
        return None

    drm_media.video_url = video_url
    drm_media.audio_url = audio_url
    drm_manifest.video_url = video_url
    drm_manifest.audio_url = audio_url
    candidate = _select_drm_stream_candidate(
        drm_media, getattr(media, "category", None)
    )
    return candidate


@router.get("/", response_model=MediaResponse)
def get_media(
    site_name: Annotated[str, Query(description="Site name")],
    media_id: Annotated[int, Query(description="Media ID")],
) -> MediaResponse:
    db_manager = MultiSiteDatabaseManager()
    site_db = db_manager.get_or_create_manager(_normalized_site(site_name))

    with site_db.get_session() as session:
        media = session.exec(
            select(MediaModel).where(MediaModel.id == media_id)
        ).first()
        if not media:
            raise HTTPException(status_code=404, detail="Media not found")
        return _serialize_media(media)


@router.post("/{site_name}/bulk", response_model=list[MediaResponse])
def get_bulk_media(site_name: str, item: MediaIDs) -> list[MediaResponse]:
    db_manager = MultiSiteDatabaseManager()
    site_db = db_manager.get_or_create_manager(_normalized_site(site_name))
    ids = _validate_ids(item.media_ids, "media_ids")

    with site_db.get_session() as session:
        stmt = select(MediaModel).where(MediaModel.id.in_(ids))
        return [_serialize_media(media) for media in session.exec(stmt).all()]


@router.post("/{site_name}/{content_type}/bulk", response_model=list[MediaResponse])
def get_bulk_media_by_content_id(
    site_name: str,
    content_type: str,
    item: ContentIDs,
) -> list[MediaResponse]:
    db_manager = MultiSiteDatabaseManager()
    site_db = db_manager.get_or_create_manager(_normalized_site(site_name))
    ids = _validate_ids(item.content_ids, "content_ids")
    content_field = _content_field(content_type)

    with site_db.get_session() as session:
        stmt = (
            select(MediaModel)
            .join(
                ContentMediaAssoModel, ContentMediaAssoModel.media_id == MediaModel.id
            )
            .where(getattr(ContentMediaAssoModel, content_field).in_(ids))
        )
        return [_serialize_media(media) for media in session.exec(stmt).all()]


@router.get("/{site_name}/by_url", response_model=MediaResponse)
def get_media_by_url(
    site_name: str,
    url: Annotated[str, Query(description="Media URL")],
) -> MediaResponse:
    if not url.strip():
        raise HTTPException(status_code=400, detail="Invalid URL format")

    db_manager = MultiSiteDatabaseManager()
    site_db = db_manager.get_or_create_manager(_normalized_site(site_name))

    with site_db.get_session() as session:
        stmt = select(MediaModel).where(MediaModel.url.like(f"%{url}%"))
        media = session.exec(stmt).first()
        if not media:
            raise HTTPException(status_code=404, detail="Media not found")
        return _serialize_media(media)


@router.get("/{site_name}/by_id", response_model=FilenameLookupResponse)
async def get_content_by_media_id(
    site_name: str,
    media_id: Annotated[int, Query(description="Stable archive media ID")],
    backend_instance: Annotated[BackendInstance, Depends(get_backend_instance)],
) -> FilenameLookupResponse:
    """Resolve associated posts and messages from a stable media identifier."""
    site_name = _normalized_site(site_name)
    cache_key = _associated_content_cache_key(site_name, "media", media_id)
    cached = await _get_cached_associated_content(backend_instance, cache_key)
    if cached is not None:
        return cached

    def lookup() -> FilenameLookupResponse:
        db_manager = MultiSiteDatabaseManager()
        site_db = db_manager.get_or_create_manager(site_name)
        with site_db.get_session() as session:
            media = session.exec(
                select(MediaModel.id).where(MediaModel.id == media_id)
            ).first()
            if media is None:
                raise HTTPException(status_code=404, detail="Media ID not found")
            return _associated_content_for_media_ids(session, {int(media_id)})

    response = await asyncio.to_thread(lookup)
    await _cache_associated_content(backend_instance, cache_key, response)
    return response


@router.get("/{site_name}/by_filename", response_model=FilenameLookupResponse)
async def get_media_by_filename(
    site_name: str,
    filename: Annotated[str, Query(description="Downloaded media filename")],
    backend_instance: Annotated[BackendInstance, Depends(get_backend_instance)],
) -> FilenameLookupResponse:
    """Find media and its associated content from a downloaded filename.

    A face record stores a local image path, while archive paths and media URLs
    can differ across machines. Search the filename across all three archive
    sources and resolve every matching media record to its linked content.
    """

    filename = filename.strip()
    if not filename:
        raise HTTPException(status_code=400, detail="Filename is required")
    site_name = _normalized_site(site_name)
    cache_key = _associated_content_cache_key(
        site_name, "filename", filename.casefold()
    )
    cached = await _get_cached_associated_content(backend_instance, cache_key)
    if cached is not None:
        return cached

    def lookup() -> FilenameLookupResponse:
        db_manager = MultiSiteDatabaseManager()
        site_db = db_manager.get_or_create_manager(site_name)
        pattern = f"%{filename}%"
        with site_db.get_session() as session:
            media_ids = {
                int(media_id)
                for media_id in session.exec(
                    select(FilePathModel.media_id).where(
                        FilePathModel.filepath.ilike(pattern)
                    )
                ).all()
            }
            media_ids.update(
                int(media_id)
                for media_id in session.exec(
                    select(MediaModel.id).where(MediaModel.url.ilike(pattern))
                ).all()
            )
            media_ids.update(
                int(media_id)
                for media_id in session.exec(
                    select(MediaUrlModel.media_id).where(
                        MediaUrlModel.url.ilike(pattern)
                    )
                ).all()
            )
            if not media_ids:
                raise HTTPException(status_code=404, detail="Media filename not found")
            return _associated_content_for_media_ids(session, media_ids)

    response = await asyncio.to_thread(lookup)
    await _cache_associated_content(backend_instance, cache_key, response)
    return response


@router.get("/{site_name}/by_filepath", response_model=FilenameLookupResponse)
async def get_media_by_filepath(
    site_name: str,
    filepath: Annotated[str, Query(description="Exact downloaded media filepath")],
    backend_instance: Annotated[BackendInstance, Depends(get_backend_instance)],
) -> FilenameLookupResponse:
    """Resolve archive content from an exact local media filepath.

    This is the fast path for consumers that have already resolved a moved
    media file. It avoids the broad filename and URL wildcard searches.
    """

    filepath = filepath.strip()
    if not filepath:
        raise HTTPException(status_code=400, detail="Filepath is required")
    site_name = _normalized_site(site_name)
    cache_key = _associated_content_cache_key(site_name, "filepath", filepath)
    cached = await _get_cached_associated_content(backend_instance, cache_key)
    if cached is not None:
        return cached

    def lookup() -> FilenameLookupResponse:
        db_manager = MultiSiteDatabaseManager()
        site_db = db_manager.get_or_create_manager(site_name)
        with site_db.get_session() as session:
            media_ids = {
                int(media_id)
                for media_id in session.exec(
                    select(FilePathModel.media_id).where(
                        FilePathModel.filepath == filepath
                    )
                ).all()
            }
            if not media_ids:
                raise HTTPException(status_code=404, detail="Media filepath not found")
            return _associated_content_for_media_ids(session, media_ids)

    response = await asyncio.to_thread(lookup)
    await _cache_associated_content(backend_instance, cache_key, response)
    return response


# ---------------------------------------------------------------------------
# Local file streaming – serves downloaded media from disk
# ---------------------------------------------------------------------------


def _build_media_resolution_context(
    session: Session,
    media: Any,
) -> _MediaResolutionContext:
    """Snapshot all database-backed resolution data before slow I/O starts."""

    user = session.exec(
        select(UserModel)
        .where(UserModel.id == media.user_id)
        .options(selectinload(UserModel.aliases))
    ).first()
    username_value = getattr(user, "username", None)
    username = str(username_value).strip() if username_value else None
    # Test doubles and partial rows may lack the relationship.
    user_aliases: list[UserAliasModel] = getattr(user, "aliases", None) or []
    aliases = tuple(
        str(getattr(alias, "username", "")).strip()
        for alias in user_aliases
        if getattr(alias, "username", None)
    )

    usernames: list[str] = []
    for name in (username, *aliases, f"u{media.user_id}"):
        cleaned = str(name or "").strip()
        if cleaned and cleaned.casefold() not in {
            item.casefold() for item in usernames
        }:
            usernames.append(cleaned)

    content_entries = tuple(resolve_all_content_info(session, media.id))
    primary_content = next(
        (
            (content_type, content_id)
            for content_type, content_id in content_entries
            if content_id is not None
        ),
        (None, None),
    )
    return _MediaResolutionContext(
        media=media,
        username=username,
        aliases=aliases,
        usernames=tuple(usernames),
        content_entries=content_entries,
        primary_content=primary_content,
    )


def _get_media_resolution_context(
    site_db: Any,
    media_id: int,
) -> _MediaResolutionContext:
    """Load and detach media resolution state using a short-lived session."""

    with site_db.get_session() as session:
        stmt = (
            select(MediaModel)
            .where(MediaModel.id == media_id)
            .options(selectinload(MediaModel.filepaths))  # type: ignore[arg-type]
            .options(selectinload(MediaModel.media_urls))  # type: ignore[arg-type]
            .options(selectinload(MediaModel.drm_manifest))  # type: ignore[arg-type]
        )
        media = session.exec(stmt).first()
        if not media:
            raise HTTPException(status_code=404, detail="Media not found")
        return _build_media_resolution_context(session, media)


def _get_site_media_resolution_context(
    site: str,
    media_id: int,
) -> _MediaResolutionContext:
    """Resolve a site manager and media snapshot in a worker thread."""

    db_manager = MultiSiteDatabaseManager()
    site_db = db_manager.get_or_create_manager(site)
    return _get_media_resolution_context(site_db, media_id)


# Accounts tried for one media item, by the stream and by a refresh alike.
_MAX_CONTENT_SOURCES = 3


@dataclass(frozen=True)
class _ContentSource:
    """A post or message that holds a media item, and an account that sees it."""

    kind: str
    content_id: int
    performer_id: int
    auth_id: int


def _content_sources(
    site: str,
    media_id: int,
    performer_id: int,
    site_db: BaseDatabaseManager | None = None,
) -> list[_ContentSource]:
    """Where the media can be fetched from again, best first.

    Performers repost media under the same id, so it can be locked in one place
    and free in another: free and bought content comes before locked content. A
    message belongs to the account it was sent to. A post is open to every
    subscribed account, in the order jobs pick them. Links are signed for the
    IP that fetched them, so the stream relays a link through these accounts in
    the same order as a refresh asks them for one.
    """

    def is_open(content: Any) -> Any:
        return and_(
            or_(content.paid.is_(True), func.coalesce(content.price, 0) == 0),
            content.deleted.is_not(True),
        )

    site_db = site_db or MultiSiteDatabaseManager().get_or_create_manager(site)
    found: list[tuple[bool, _ContentSource]] = []
    message, post = cast(Any, MessageModel), cast(Any, PostModel)
    asso = cast(Any, ContentMediaAssoModel)
    with site_db.get_session() as session:
        messages = session.exec(
            select(message.id, message.user_id, message.receiver_id, is_open(message))
            .join(asso, asso.message_id == message.id)
            .join(UserAuthModel, cast(Any, UserAuthModel.user_id) == message.receiver_id)
            .where(asso.media_id == media_id, cast(Any, UserAuthModel.active).is_(True))
            .order_by(
                is_open(message).desc(),
                message.paid.desc().nulls_last(),
                message.id.desc(),
            )
            .limit(_MAX_CONTENT_SOURCES)
        ).all()
        found.extend(
            (opens, _ContentSource("message", message_id, sender_id, receiver_id))
            for message_id, sender_id, receiver_id, opens in messages
        )

        posts = session.exec(
            select(post.id, is_open(post))
            .join(asso, asso.post_id == post.id)
            .where(asso.media_id == media_id)
            .order_by(is_open(post).desc(), post.id.desc())
            .limit(_MAX_CONTENT_SOURCES)
        ).all()
        if posts:
            subscriptions = get_subscribed_auths(session, performer_id)
            found.extend(
                (opens, _ContentSource("post", post_id, performer_id, subscription.auth_id))
                for post_id, opens in posts
                for subscription in subscriptions
            )
    found.sort(key=lambda item: not item[0])
    sources = [source for _opens, source in found]
    return list(dict.fromkeys(sources))[:_MAX_CONTENT_SOURCES]


async def _playable_remote_candidates(
    site: str, media: Any
) -> list[_RemoteStreamCandidate]:
    """Unexpired links for the media, each with the accounts to relay it through.

    A protected video's link is a manifest, which only the DRM routes can serve.
    """

    candidates = [
        candidate
        for candidate in iter_remote_stream_candidates(media)
        if not urlparse(candidate.url).path.endswith((".mpd", ".m3u8"))
    ]
    if not candidates:
        return []
    media_url = str(getattr(media, "url", None) or "").strip()
    expanded: list[_RemoteStreamCandidate] = []
    for candidate in candidates:
        if candidate.url == media_url:
            # media.url doesn't record which account fetched it.
            sources = await asyncio.to_thread(
                _content_sources, site, media.id, media.user_id
            )
            expanded.extend(
                _RemoteStreamCandidate(url=candidate.url, auth_id=auth_id)
                for auth_id in dict.fromkeys(source.auth_id for source in sources)
                if auth_id != candidate.auth_id
            )
        expanded.append(candidate)
    return expanded


async def _resolve_stored_media_file(
    context: _MediaResolutionContext,
    config: UltimaScraperCollectionConfig,
    site: str,
) -> Path | None:
    """Resolve an exact or renamed file from configured performer storage."""

    media = context.media

    def find_exact_file() -> tuple[Path | None, Path | None]:
        stale_filepath: Path | None = None
        for fp in sorted(media.filepaths, key=lambda filepath: filepath.preview):
            candidate = Path(fp.filepath)
            if candidate.is_file():
                return candidate, stale_filepath
            stale_filepath = stale_filepath or candidate
        return None, stale_filepath

    exact_file, stale_filepath = await asyncio.to_thread(find_exact_file)
    if exact_file is not None:
        return exact_file

    if stale_filepath is None:
        return None

    try:
        return await asyncio.wait_for(
            asyncio.to_thread(
                find_performer_media_file,
                config,
                site_name=site,
                usernames=list(context.usernames),
                filename_stem=stale_filepath.stem,
                suffix=stale_filepath.suffix,
            ),
            timeout=_MEDIA_RENAME_SEARCH_TIMEOUT_SECONDS,
        )
    except TimeoutError:
        logger.warning(
            "Timed out searching renamed file for media %d after %d seconds",
            media.id,
            _MEDIA_RENAME_SEARCH_TIMEOUT_SECONDS,
        )
        return None


async def _resolve_configured_media_file(
    context: _MediaResolutionContext,
    config: UltimaScraperCollectionConfig,
    site: str,
) -> Path | None:
    """Reconstruct configured download paths when database paths are absent."""

    media = context.media
    if not media.url:
        return None

    filenames = candidate_filenames(
        config,
        site,
        media.user_id,
        media.id,
        media.url,
        getattr(media, "category", None),
        getattr(media, "created_at", None),
    )
    if not filenames:
        return None

    media_type = getattr(media, "category", None) or ""
    created_at = getattr(media, "created_at", None)
    content_entries = context.content_entries or (("", None),)

    def resolve_from_config() -> Path | None:
        for content_type_str, content_id in content_entries:
            try:
                return resolve_media_path(
                    config,
                    site,
                    media.user_id,
                    context.username,
                    filenames,
                    content_type_str,
                    candidate_content_values(content_id),
                    media_type,
                    media.id,
                    created_at if isinstance(created_at, datetime) else None,
                    context.aliases,
                )
            except HTTPException:
                continue
        return None

    return await asyncio.to_thread(resolve_from_config)


def _merge_cookie_headers(*values: str) -> str:
    return "; ".join(value.strip().strip(";") for value in values if value.strip())


async def _resolve_remote_request_context(
    backend_manager: BackendManager,
    site: str,
    candidate: _RemoteStreamCandidate,
) -> _RemoteRequestContext:
    """Load stored CDN headers without creating a deprecated API session."""

    account_context: AccountRequestContext | None = await asyncio.to_thread(
        backend_manager.get_account_request_context,
        site,
        candidate.auth_id,
    )
    return _RemoteRequestContext(
        cookie_header=_merge_cookie_headers(
            account_context.cookie if account_context is not None else "",
            candidate.custom_cookies,
        ),
        authorization=(
            account_context.authorization if account_context is not None else ""
        ),
        user_agent=account_context.user_agent if account_context is not None else "",
        proxy_url=account_context.proxy_url if account_context is not None else None,
    )


async def _resolve_media_file(
    context: _MediaResolutionContext,
    config: UltimaScraperCollectionConfig,
    site: str,
) -> Path | None:
    file_path = await _resolve_stored_media_file(context, config, site)
    if file_path is None:
        file_path = await _resolve_configured_media_file(context, config, site)
    return file_path


async def _remote_thumbnail_source_is_reachable(
    backend_manager: BackendManager,
    site: str,
    candidate: _RemoteStreamCandidate,
    *,
    request_context: _RemoteRequestContext | None = None,
) -> bool:
    """Quickly verify a CDN source without logging into the site API."""

    validate_outbound_url(
        candidate.url,
        allowed_domains=_DEFAULT_MEDIA_PROXY_ALLOWED_DOMAINS,
    )

    resolved_context = request_context or await _resolve_remote_request_context(
        backend_manager,
        site,
        candidate,
    )
    headers: dict[str, str] = {}
    if resolved_context.cookie_header:
        headers["Cookie"] = resolved_context.cookie_header
    if resolved_context.authorization:
        headers["Authorization"] = resolved_context.authorization
    if resolved_context.user_agent:
        headers["User-Agent"] = resolved_context.user_agent

    proxy_url = resolved_context.proxy_url
    proxy_scheme = urlparse(proxy_url).scheme.lower() if proxy_url else ""
    connector = (
        ProxyConnector.from_url(proxy_url)
        if proxy_url and proxy_scheme.startswith("socks")
        else None
    )
    request_proxy = proxy_url if proxy_scheme in {"http", "https"} else None

    async def probe() -> bool:
        timeout = aiohttp.ClientTimeout(total=_REMOTE_THUMBNAIL_PROBE_TIMEOUT_SECONDS)
        async with aiohttp.ClientSession(
            timeout=timeout,
            connector=connector,
            trust_env=False,
        ) as client, client.head(
            candidate.url,
            headers=headers,
            proxy=request_proxy,
            allow_redirects=True,
        ) as response:
            return 200 <= response.status < 400

    try:
        return await asyncio.wait_for(
            probe(),
            timeout=_REMOTE_THUMBNAIL_PROBE_TIMEOUT_SECONDS,
        )
    except (TimeoutError, HTTPException):
        logger.info("Checking a remote thumbnail source timed out")
    except Exception as exc:  # noqa: BLE001 - its text can hold the signed URL
        logger.info(
            "Checking a remote thumbnail source failed: %s", type(exc).__name__
        )
    return False


async def resolve_local_media_file(
    site_name: str,
    media_id: int,
    config: UltimaScraperCollectionConfig,
) -> Path | None:
    """The media's file on this backend's disk, or None (never a remote copy)."""

    site = _normalized_site(site_name)
    try:
        context = await asyncio.to_thread(
            _get_site_media_resolution_context,
            site,
            media_id,
        )
    except HTTPException as exc:
        if exc.status_code == 404:
            return None
        raise
    return await _resolve_media_file(context, config, site)


@router.get("/stream/{site_name}/{media_id}", response_model=None)
async def stream_local_media(
    site_name: str,
    media_id: int,
    config: Annotated[UltimaScraperCollectionConfig, Depends(get_config)],
    backend_manager: Annotated[BackendManager, Depends(get_backend_manager)],
    local_only: Annotated[
        bool,
        Query(description="Serve only a file on disk; 404 instead of fetching it from the site"),
    ] = False,
    remote_only: Annotated[
        bool,
        Query(description="Stream only from the site; 404 instead of serving a file on disk"),
    ] = False,
    range_header: Annotated[str | None, Header(alias="Range")] = None,
) -> FileResponse | StreamingResponse:
    """Stream a media item from the site, or from disk when the site can't serve it.

    A stored link that hasn't expired is relayed first; the downloaded file is
    the fallback. DRM video is the exception: the site's copy is encrypted, so
    it is only relayed when there is no file.

    A damaged file or a broken stream only shows while it plays, so a player
    steps through the sources itself: ``remote_only``, then ``local_only``,
    then ``POST /media/refresh`` and ``remote_only`` again.
    """

    if local_only and remote_only:
        raise HTTPException(
            status_code=400, detail="Choose either local_only or remote_only"
        )

    site = _normalized_site(site_name)
    context = await asyncio.to_thread(
        _get_site_media_resolution_context,
        site,
        media_id,
    )
    media = context.media

    async def relay(
        candidates: list[_RemoteStreamCandidate],
    ) -> StreamingResponse | None:
        # Links are signed: log the account, never the URL.
        for candidate in candidates:
            try:
                return await proxy_stream_url(
                    candidate.url,
                    site,
                    backend_manager,
                    candidate.auth_id,
                    custom_cookies=candidate.custom_cookies,
                    playback=True,
                    range_header=range_header,
                )
            except HTTPException as exc:
                logger.warning(
                    "Streaming media %d through account %s failed with status %d",
                    media_id,
                    candidate.auth_id,
                    exc.status_code,
                )
            except Exception as exc:  # noqa: BLE001 - its text can hold the signed URL
                logger.warning(
                    "Streaming media %d through account %s failed: %s",
                    media_id,
                    candidate.auth_id,
                    type(exc).__name__,
                )
        return None

    # Database sessions are already closed before storage/network work starts.
    if not local_only:
        response = await relay(await _playable_remote_candidates(site, media))
        if response is not None:
            return response
        if remote_only:
            raise HTTPException(
                status_code=404, detail="The site has no playable link for this media"
            )

    file_path = await _resolve_media_file(context, config, site)
    if file_path is not None:
        content_type, _ = mimetypes.guess_type(str(file_path))
        return FileResponse(
            path=file_path,
            media_type=content_type or "application/octet-stream",
            filename=file_path.name,
            headers={"Cache-Control": "public, max-age=86400"},
        )

    if not local_only:
        drm_candidate = await _resolve_drm_stream_candidate(
            None,
            media,
            site,
            backend_manager,
            primary_content=context.primary_content,
        )
        if drm_candidate is not None:
            response = await relay([drm_candidate])
            if response is not None:
                return response

    raise HTTPException(status_code=404, detail="File not found on disk")


# ---------------------------------------------------------------------------
# Check – finds damage in a downloaded video, and has it replaced
# ---------------------------------------------------------------------------

# The sites with numeric content ids whose media the relay can serve.
_REFRESHABLE_SITES = frozenset({"onlyfans", "fansly"})
# A check reads the whole file, so one runs at a time.
_file_check_slot = asyncio.Semaphore(1)
_FILE_CHECK_CACHE_MAX_ENTRIES = 1000
# Files found by name that have no filepaths row to save a check for.
_unlisted_file_checks: OrderedDict[Path, FileCheck] = OrderedDict()
_running_file_checks: dict[Path, asyncio.Task[FileCheck | None]] = {}

# A link that didn't bring a sound copy isn't downloaded again within this time.
_MEDIA_REPAIR_WINDOW_SECONDS = 3600.0
_MEDIA_REPAIR_TIMEOUT_SECONDS = 3600.0
_MEDIA_REPAIR_CACHE_MAX_ENTRIES = 1000
_media_repairs: OrderedDict[tuple[str, int, str], tuple[float, asyncio.Task[None]]] = (
    OrderedDict()
)


class MediaFileCheckResponse(BaseModel):
    """Whether the file on disk is sound; ``missing`` when there is none."""

    status: FileStatus | Literal["missing"]
    #: Where in the video the damage starts, when that is known.
    damaged_at_seconds: float | None = None
    #: A fresh copy is being downloaded to replace the file.
    repairing: bool = False
    #: The site's copy is protected: it plays through the DRM routes.
    drm: bool = False


async def _run_file_check(
    site: str, media_id: int, path: Path, filepath_id: int | None, backend: BackendInstance
) -> FileCheck | None:
    async with _file_check_slot:
        check = await asyncio.to_thread(check_video, path)
    if check is None:
        return None
    if check.status == "damaged":
        logger.warning("%s is damaged at %ss", path, check.damaged_at_seconds)
    if filepath_id is not None and backend.redis is not None:
        try:
            await save_file_check(
                DatabaseWriteClient(backend.redis), site, media_id, [filepath_id], check
            )
        except Exception:
            logger.warning("Could not save the check of %s", path, exc_info=True)
    return check


async def _checked_file(
    site: str, media_id: int, path: Path, filepath_id: int | None, backend: BackendInstance
) -> FileCheck | None:
    """The file's check: the last one while the file is unchanged, or a new one."""

    def saved_check() -> FileCheck | None:
        if filepath_id is None:
            check = _unlisted_file_checks.get(path)
        else:
            site_db = MultiSiteDatabaseManager().get_or_create_manager(site)
            with site_db.get_session() as session:
                check = load_file_check(session, filepath_id)
        return check if check is not None and check.holds_for(path) else None

    check = await asyncio.to_thread(saved_check)
    if check is None:
        task = _running_file_checks.get(path)
        if task is None:
            task = asyncio.create_task(_run_file_check(site, media_id, path, filepath_id, backend))
            _running_file_checks[path] = task
            task.add_done_callback(lambda _done: _running_file_checks.pop(path, None))
        # Shielded: a player that goes away must not stop it for the others.
        check = await asyncio.shield(task)
    if check is not None and filepath_id is None:
        _unlisted_file_checks.pop(path, None)
        _unlisted_file_checks[path] = check
        while len(_unlisted_file_checks) > _FILE_CHECK_CACHE_MAX_ENTRIES:
            _unlisted_file_checks.popitem(last=False)
    return check


async def _run_repair(
    site: str,
    media_id: int,
    filepath_id: int,
    link_id: str,
    auth_ids: list[int],
    backend_manager: BackendManager,
) -> None:
    window = int(time.time() // _MEDIA_REPAIR_WINDOW_SECONDS)
    for auth_id in auth_ids:
        result = await backend_manager.submit_worker_api_command(
            site,
            "repair_media",
            {"media_id": media_id, "filepath_id": filepath_id},
            auth_id,
            timeout_seconds=_MEDIA_REPAIR_TIMEOUT_SECONDS,
            idempotency_key=f"repair:{site}:{filepath_id}:{auth_id}:{link_id}:{window}",
        )
        reason = (result.payload or {}).get("reason")
        logger.info(
            "Repairing media %d through account %s: %s",
            media_id,
            auth_id,
            ("repaired" if reason is None else reason) if result.success else "failed",
        )
        # Links are signed for one account's IP: only a refusal is worth
        # another account.
        if not result.success or reason != "refused":
            return


async def _start_repair(
    site: str, media: Any, filepath_id: int, backend_manager: BackendManager
) -> bool:
    """Have a worker replace the damaged file if the site has a link for it."""

    if site not in _REFRESHABLE_SITES or getattr(media, "drm", False):
        return False
    links = [candidate.url for candidate in iter_remote_stream_candidates(media)]
    if not links:
        return False
    link_id = hashlib.sha256("\n".join(links).encode()).hexdigest()[:16]
    key = (site, filepath_id, link_id)
    now = time.monotonic()
    started = _media_repairs.get(key)
    if started is None or now - started[0] >= _MEDIA_REPAIR_WINDOW_SECONDS:
        sources = await asyncio.to_thread(
            _content_sources, site, media.id, media.user_id
        )
        auth_ids = list(dict.fromkeys(source.auth_id for source in sources))
        if not auth_ids:
            return False
        started = _media_repairs.get(key)
        if started is None or now - started[0] >= _MEDIA_REPAIR_WINDOW_SECONDS:
            task = asyncio.create_task(
                _run_repair(
                    site, media.id, filepath_id, link_id, auth_ids, backend_manager
                )
            )
            _media_repairs.pop(key, None)
            started = _media_repairs[key] = (now, task)
            while len(_media_repairs) > _MEDIA_REPAIR_CACHE_MAX_ENTRIES:
                _media_repairs.popitem(last=False)
    return not started[1].done()


async def _check_media_file(
    site: str,
    media_id: int,
    config: UltimaScraperCollectionConfig,
    backend: BackendInstance,
    backend_manager: BackendManager,
) -> MediaFileCheckResponse:
    context = await asyncio.to_thread(
        _get_site_media_resolution_context, site, media_id
    )
    drm = bool(getattr(context.media, "drm", False))
    path = await _resolve_media_file(context, config, site)
    if path is None:
        return MediaFileCheckResponse(status="missing", drm=drm)
    filepath_id = next(
        (row.id for row in context.media.filepaths if Path(row.filepath) == path), None
    )
    check = await _checked_file(site, media_id, path, filepath_id, backend)
    if check is None:
        return MediaFileCheckResponse(status="missing", drm=drm)
    repairing = (
        check.status == "damaged"
        and filepath_id is not None
        and await _start_repair(site, context.media, filepath_id, backend_manager)
    )
    return MediaFileCheckResponse(
        status=check.status,
        damaged_at_seconds=check.damaged_at_seconds,
        repairing=repairing,
        drm=drm,
    )


class MediaSourceResponse(BaseModel):
    """What is on record about a media item; the disk and the site aren't asked."""

    #: The site's copy is protected: it plays through the DRM routes.
    drm: bool
    #: A downloaded file is on record.
    saved: bool


@router.get("/source/{site_name}/{media_id}")
async def get_media_source(site_name: str, media_id: int) -> MediaSourceResponse:
    """Tell a player which source to try first."""

    context = await asyncio.to_thread(
        _get_site_media_resolution_context, _normalized_site(site_name), media_id
    )
    return MediaSourceResponse(
        drm=bool(getattr(context.media, "drm", False)),
        saved=any(not row.preview for row in context.media.filepaths),
    )


@router.post("/check/{site_name}/{media_id}")
async def check_media_file(
    site_name: str,
    media_id: int,
    config: Annotated[UltimaScraperCollectionConfig, Depends(get_config)],
    backend: Annotated[BackendInstance, Depends(get_backend_instance)],
    backend_manager: Annotated[BackendManager, Depends(get_backend_manager)],
) -> MediaFileCheckResponse:
    """Check the downloaded video for damage, and replace it if the site can.

    Streaming hides a damaged file until the site no longer has the video, so a
    player asks for this while it plays. A sound result is kept until the file
    changes.
    """

    return await _check_media_file(
        _normalized_site(site_name), media_id, config, backend, backend_manager
    )


# ---------------------------------------------------------------------------
# Refresh – fetches a media item's post or message again for a new link
# ---------------------------------------------------------------------------

# A repeated request within this time gets the last answer, not another API call.
_MEDIA_REFRESH_COOLDOWN_SECONDS = 300.0
_MEDIA_REFRESH_TIMEOUT_SECONDS = 60.0
_MEDIA_REFRESH_CACHE_MAX_ENTRIES = 1000

type MediaRefreshStatus = Literal[
    "refreshed", "locked", "no_account", "unsupported", "failed"
]


class MediaRefreshResponse(BaseModel):
    """What asking the site for the media again came to."""

    status: MediaRefreshStatus
    #: A link that can be streamed was saved.
    playable: bool = False


# Holds the tasks no request waits for, so they aren't garbage collected.
_background_checks: set[asyncio.Task[MediaFileCheckResponse]] = set()
_media_refreshes: OrderedDict[
    tuple[str, int], tuple[float, asyncio.Task[MediaRefreshResponse]]
] = OrderedDict()


async def _refresh_media_content(
    site: str, media_id: int, backend_manager: BackendManager
) -> MediaRefreshResponse:
    if site not in _REFRESHABLE_SITES:
        return MediaRefreshResponse(status="unsupported")

    context = await asyncio.to_thread(
        _get_site_media_resolution_context, site, media_id
    )
    sources = await asyncio.to_thread(
        _content_sources, site, media_id, context.media.user_id
    )
    if not sources:
        return MediaRefreshResponse(status="no_account")

    # API processes don't share _media_refreshes: within one window they join
    # the same worker job instead.
    window = int(time.time() // _MEDIA_REFRESH_COOLDOWN_SECONDS)
    status: MediaRefreshStatus = "failed"
    for source in sources:
        result = await backend_manager.submit_worker_api_command(
            site,
            "refresh_content",
            {
                "kind": source.kind,
                "content_id": source.content_id,
                "performer_id": source.performer_id,
                "media_id": media_id,
            },
            source.auth_id,
            timeout_seconds=_MEDIA_REFRESH_TIMEOUT_SECONDS,
            idempotency_key=(
                f"content:{site}:{source.kind}:{source.content_id}:"
                f"{media_id}:{source.auth_id}:{window}"
            ),
        )
        payload = result.payload or {}
        if not result.success:
            logger.warning(
                "Refreshing %s %s for media %d through account %s failed",
                source.kind,
                source.content_id,
                media_id,
                source.auth_id,
            )
            if payload.get("pending"):
                # The workers are busy: asking again would only queue more.
                break
            continue
        if payload.get("saved"):
            return MediaRefreshResponse(
                status="refreshed", playable=bool(payload.get("has_link"))
            )
        status = "locked"
    return MediaRefreshResponse(status=status)


@router.post("/refresh/{site_name}/{media_id}")
async def refresh_media(
    site_name: str,
    media_id: int,
    config: Annotated[UltimaScraperCollectionConfig, Depends(get_config)],
    backend: Annotated[BackendInstance, Depends(get_backend_instance)],
    backend_manager: Annotated[BackendManager, Depends(get_backend_manager)],
) -> MediaRefreshResponse:
    """Fetch the media's post or message from the site again and save it.

    For a media item that neither streams nor plays from disk. Requests for the
    same item share one refresh, and its answer stands for five minutes. With a
    working link again, a damaged file is replaced too.
    """

    key = (_normalized_site(site_name), media_id)
    now = time.monotonic()
    started = _media_refreshes.get(key)
    if started is None or now - started[0] >= _MEDIA_REFRESH_COOLDOWN_SECONDS:
        _media_refreshes.pop(key, None)
        started = (
            now,
            asyncio.create_task(_refresh_media_content(*key, backend_manager)),
        )
        _media_refreshes[key] = started
        while len(_media_refreshes) > _MEDIA_REFRESH_CACHE_MAX_ENTRIES:
            _media_refreshes.popitem(last=False)
    # Shielded: a player that goes away must not cancel it for the others.
    response = await asyncio.shield(started[1])
    if response.playable:
        repair = asyncio.create_task(
            _check_media_file(*key, config, backend, backend_manager)
        )
        _background_checks.add(repair)
        repair.add_done_callback(_background_checks.discard)
    return response


# ---------------------------------------------------------------------------
# Thumbnail – serves (or generates on the fly) a thumbnail for a media item
# ---------------------------------------------------------------------------

from ...helpers.thumbnails import (
    claim_protected_thumbnail,
    get_or_create_remote_thumbnail,
    get_or_create_thumbnail,
    get_remote_thumbnail_path,
    release_protected_thumbnail,
    save_remote_thumbnail,
)

_MAX_SITE_THUMBNAIL_BYTES = 20 * 1024 * 1024


def _thumbnails_directory(config: UltimaScraperCollectionConfig) -> Path:
    configured = getattr(config.settings, "thumbnails_directory", None)
    return Path(configured) if configured else Path.home() / ".cache" / "thumbnails"


async def _save_site_thumbnail(
    media: Any,
    *,
    site: str,
    media_id: int,
    thumbnails_dir: Path,
    backend_manager: BackendManager,
) -> Path | None:
    """Fetch the site's own thumbnail through the account its link is for."""

    for record in getattr(media, "media_urls", []) or []:
        link = getattr(record, "thumbnail_url", None)
        if not _is_url_usable(link):
            continue
        try:
            response = await proxy_stream_url(
                str(link), site, backend_manager, _coerce_int(record.auth_id), playback=True
            )
            picture = bytearray()
            async with contextlib.aclosing(cast(Any, response.body_iterator)) as chunks:
                async for chunk in chunks:
                    picture += chunk
                    if len(picture) > _MAX_SITE_THUMBNAIL_BYTES:
                        raise ValueError("too large")
        except Exception as exc:  # noqa: BLE001 - its text can hold the signed URL
            logger.warning(
                "Fetching the site's thumbnail of media %d failed: %s",
                media_id,
                getattr(exc, "status_code", None) or type(exc).__name__,
            )
            continue
        with tempfile.NamedTemporaryFile(prefix="usr-thumbnail-") as file:
            file.write(picture)
            file.flush()
            async with _thumbnail_generation_slots:
                path = await asyncio.to_thread(
                    get_or_create_remote_thumbnail,
                    file.name,
                    f"{site}:{media_id}",
                    thumbnails_dir,
                )
        if path is not None:
            return path
    return None


async def _generate_remote_media_thumbnail(
    *,
    context: _MediaResolutionContext,
    site: str,
    media_id: int,
    thumbnails_dir: Path,
    is_video: bool,
    backend_manager: BackendManager,
) -> Path | None:
    """Resolve and generate a remote thumbnail after its inbound request ends."""

    media = context.media

    async def try_candidates(
        candidates: Iterable[_RemoteStreamCandidate],
    ) -> Path | None:
        for remote_candidate in candidates:
            try:
                request_context = await _resolve_remote_request_context(
                    backend_manager,
                    site,
                    remote_candidate,
                )
                if not await _remote_thumbnail_source_is_reachable(
                    backend_manager,
                    site,
                    remote_candidate,
                    request_context=request_context,
                ):
                    continue
                async with _thumbnail_generation_slots:
                    remote_thumb_path = await asyncio.to_thread(
                        get_or_create_remote_thumbnail,
                        remote_candidate.url,
                        f"{site}:{media_id}",
                        thumbnails_dir,
                        is_video=is_video,
                        custom_cookies=request_context.cookie_header,
                        user_agent=request_context.user_agent,
                        authorization=request_context.authorization,
                        proxy_url=request_context.proxy_url,
                    )
            except HTTPException:
                logger.warning(
                    "Rejected remote thumbnail candidate for media %d",
                    media_id,
                )
                continue
            if remote_thumb_path is not None:
                return remote_thumb_path
        return None

    thumb_path = await _save_site_thumbnail(
        media,
        site=site,
        media_id=media_id,
        thumbnails_dir=thumbnails_dir,
        backend_manager=backend_manager,
    )
    if thumb_path is None:
        thumb_path = await try_candidates(await _playable_remote_candidates(site, media))
    if thumb_path is not None:
        return thumb_path

    # Reuse already-resolved DRM URLs, but never log into the site API from a
    # thumbnail job. Active DRM resolution belongs to the worker pool.
    drm_candidate = await _resolve_drm_stream_candidate(
        None,
        media,
        site,
        backend_manager,
        primary_content=context.primary_content,
        allow_api_login=False,
    )
    if drm_candidate is None:
        return None
    return await try_candidates((drm_candidate,))


async def _run_deferred_remote_thumbnail_job(
    job_key: str,
    *,
    context: _MediaResolutionContext,
    site: str,
    media_id: int,
    thumbnails_dir: Path,
    is_video: bool,
    backend_manager: BackendManager,
) -> None:
    """Run remote work in the background and retain short-lived failures."""

    thumb_path: Path | None = None
    try:
        async with _remote_thumbnail_resolution_slots:
            thumb_path = await _generate_remote_media_thumbnail(
                context=context,
                site=site,
                media_id=media_id,
                thumbnails_dir=thumbnails_dir,
                is_video=is_video,
                backend_manager=backend_manager,
            )
    except Exception:
        logger.exception("Deferred thumbnail generation failed for %s", job_key)
    finally:
        if thumb_path is None or not thumb_path.exists():
            _remember_remote_thumbnail_failure(job_key)
        else:
            _remote_thumbnail_failures.pop(job_key, None)
        _remote_thumbnail_jobs.pop(job_key, None)


def _deferred_thumbnail_response() -> Response:
    return Response(
        status_code=202,
        headers={"Retry-After": "1", "Cache-Control": "no-store"},
    )


@router.get("/thumbnail/{site_name}/{media_id}", response_model=None)
async def get_media_thumbnail(
    site_name: str,
    media_id: int,
    config: Annotated[UltimaScraperCollectionConfig, Depends(get_config)],
    backend_manager: Annotated[BackendManager, Depends(get_backend_manager)],
    local_only: Annotated[bool, Query()] = False,
    remote_only: Annotated[bool, Query()] = False,
) -> FileResponse | Response:
    """Return a thumbnail for a media item, generating one if needed.

    Thumbnails follow the XDG spec and are stored in the configured
    ``thumbnails_directory/large/`` folder as PNG files.
    """
    if local_only and remote_only:
        raise HTTPException(
            status_code=400,
            detail="local_only and remote_only cannot both be enabled",
        )
    site = _normalized_site(site_name)

    thumbnails_dir = _thumbnails_directory(config)

    cache_key = f"{site}:{media_id}"

    def thumbnail_response(path: Path) -> FileResponse:
        return FileResponse(
            path=path,
            media_type="image/png",
            filename=path.name,
            headers={"Cache-Control": "public, max-age=604800"},
        )

    if not local_only:
        # Polls for deferred work never touch the database or wait behind
        # FFmpeg. This keeps same-origin browser connections free for paging.
        remote_thumb_path = get_remote_thumbnail_path(cache_key, thumbnails_dir)
        if remote_thumb_path.exists():
            _remote_thumbnail_failures.pop(cache_key, None)
            return thumbnail_response(remote_thumb_path)

    if remote_only:
        now = time.monotonic()
        _prune_remote_thumbnail_failures(now)
        failure_until = _remote_thumbnail_failures.get(cache_key)
        if failure_until is not None:
            _remote_thumbnail_failures.move_to_end(cache_key)
            if failure_until > now:
                raise HTTPException(
                    status_code=404,
                    detail="No reachable thumbnail source found",
                )
            _remote_thumbnail_failures.pop(cache_key, None)

        if cache_key in _remote_thumbnail_jobs:
            return _deferred_thumbnail_response()

    context = await asyncio.to_thread(
        _get_site_media_resolution_context,
        site,
        media_id,
    )
    media = context.media

    is_video = (media.category or "").lower() in ("video", "videos")

    if remote_only:
        if len(_remote_thumbnail_jobs) >= _REMOTE_THUMBNAIL_JOB_LIMIT:
            return _deferred_thumbnail_response()
        task = asyncio.create_task(
            _run_deferred_remote_thumbnail_job(
                cache_key,
                context=context,
                site=site,
                media_id=media_id,
                thumbnails_dir=thumbnails_dir,
                is_video=is_video,
                backend_manager=backend_manager,
            )
        )
        _remote_thumbnail_jobs[cache_key] = task
        return _deferred_thumbnail_response()

    # The database connection is released before storage scans or FFmpeg.
    source_file = await _resolve_stored_media_file(context, config, site)
    if source_file is None:
        source_file = await _resolve_configured_media_file(context, config, site)

    is_video = is_video or (
        source_file is not None
        and source_file.suffix.lower() in {".mp4", ".m4v", ".mov", ".webm", ".mkv"}
    )
    thumb_path: Path | None = None
    if source_file is not None:
        async with _thumbnail_generation_slots:
            thumb_path = await asyncio.to_thread(
                get_or_create_thumbnail,
                source_file,
                thumbnails_dir,
                is_video=is_video,
            )
    elif local_only:
        # Library grids use this mode so a stale downloaded-file record cannot
        # silently become a long-running remote FFmpeg job.
        raise HTTPException(status_code=404, detail="Local thumbnail source not found")
    else:
        thumb_path = await _generate_remote_media_thumbnail(
            context=context,
            site=site,
            media_id=media_id,
            thumbnails_dir=thumbnails_dir,
            is_video=is_video,
            backend_manager=backend_manager,
        )

        if thumb_path is None:
            raise HTTPException(
                status_code=404,
                detail="No reachable thumbnail source found",
            )

    if thumb_path is None or not thumb_path.exists():
        raise HTTPException(status_code=500, detail="Thumbnail generation failed")

    return thumbnail_response(thumb_path)


# ---------------------------------------------------------------------------
# Media proxy – streams CDN content through the auth's session (with proxy)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _MediaProxyCacheEntry:
    content_type: str
    data: bytes
    expires_at: float


class _MediaProxyCache:
    """Byte-bounded TTL/LRU cache for small proxied media responses."""

    def __init__(
        self,
        *,
        max_bytes: int,
        max_entry_bytes: int,
        ttl_seconds: int,
        max_entries: int = 500,
    ) -> None:
        self.max_bytes = max(0, max_bytes)
        self.max_entry_bytes = max(0, min(max_entry_bytes, self.max_bytes))
        self.ttl_seconds = max(0, ttl_seconds)
        self.max_entries = max(0, max_entries)
        self._entries: OrderedDict[str, _MediaProxyCacheEntry] = OrderedDict()
        self._total_bytes = 0

    def get(self, key: str) -> tuple[str, bytes] | None:
        entry = self._entries.get(key)
        if entry is None:
            return None
        if entry.expires_at <= time.monotonic():
            self._remove(key)
            return None
        self._entries.move_to_end(key)
        return entry.content_type, entry.data

    def put(self, key: str, content_type: str, data: bytes) -> bool:
        size = len(data)
        if (
            not self.max_bytes
            or not self.max_entry_bytes
            or not self.ttl_seconds
            or not self.max_entries
            or size <= 0
            or size > self.max_entry_bytes
        ):
            return False

        self._remove(key)
        now = time.monotonic()
        self._purge_expired(now)
        while self._entries and (
            self._total_bytes + size > self.max_bytes
            or len(self._entries) >= self.max_entries
        ):
            oldest_key = next(iter(self._entries))
            self._remove(oldest_key)

        self._entries[key] = _MediaProxyCacheEntry(
            content_type=content_type,
            data=data,
            expires_at=now + self.ttl_seconds,
        )
        self._total_bytes += size
        return True

    def clear(self) -> None:
        self._entries.clear()
        self._total_bytes = 0

    def stats(self) -> dict[str, int]:
        self._purge_expired(time.monotonic())
        return {
            "entries": len(self._entries),
            "bytes": self._total_bytes,
            "max_bytes": self.max_bytes,
            "max_entry_bytes": self.max_entry_bytes,
            "max_entries": self.max_entries,
            "ttl_seconds": self.ttl_seconds,
        }

    def _remove(self, key: str) -> None:
        entry = self._entries.pop(key, None)
        if entry is not None:
            self._total_bytes -= len(entry.data)

    def _purge_expired(self, now: float) -> None:
        expired = [
            key for key, entry in self._entries.items() if entry.expires_at <= now
        ]
        for key in expired:
            self._remove(key)


_proxy_cache = _MediaProxyCache(
    max_bytes=_env_int("USR_MEDIA_PROXY_CACHE_MAX_BYTES", 128 * 1024 * 1024),
    max_entry_bytes=_env_int("USR_MEDIA_PROXY_CACHE_MAX_ENTRY_BYTES", 2 * 1024 * 1024),
    ttl_seconds=_env_int("USR_MEDIA_PROXY_CACHE_TTL_SECONDS", 15 * 60),
    max_entries=_env_int("USR_MEDIA_PROXY_CACHE_MAX_ENTRIES", 500),
)


def get_media_proxy_cache_stats() -> dict[str, int]:
    """Return bounded proxy-cache usage for process memory telemetry."""
    _prune_remote_thumbnail_failures(time.monotonic())
    return {
        **_proxy_cache.stats(),
        "thumbnail_jobs": len(_remote_thumbnail_jobs),
        "thumbnail_job_limit": _REMOTE_THUMBNAIL_JOB_LIMIT,
        "thumbnail_failures": len(_remote_thumbnail_failures),
        "thumbnail_failure_limit": _REMOTE_THUMBNAIL_FAILURE_CACHE_MAX_ENTRIES,
    }


_DEFAULT_MEDIA_PROXY_ALLOWED_DOMAINS = [
    "onlyfans.com",
    "fansly.com",
    "ipwho.is",
    "checkip.amazonaws.com",
    "ipv4.download.thinkbroadband.com",
]


# How long a player waits for the site to answer before the next source, and
# how long a started stream may go without data.
_PLAYBACK_RESPONSE_TIMEOUT_SECONDS = 15.0
_PLAYBACK_READ_TIMEOUT_SECONDS = 60.0
# How long a player may stop reading before the site's connection is let go. A
# video held open keeps its unsent data at the account's proxy.
_PLAYER_IDLE_SECONDS = 60.0
# A player asks for a protected video in many small parts.
_PLAYBACK_KEEPALIVE_SECONDS = 60.0
_PLAYBACK_DNS_CACHE_SECONDS = 300
_DNS_NEXT_TRY_SECONDS = 0.5
_DNS_TRIES = 6


class _PlaybackResolver(aiohttp.ThreadedResolver):
    """Asks for IPv4 alone, and again every half second until an answer arrives.

    Some DNS servers drop questions that arrive together, as those for IPv4 and
    IPv6 do. The system asks again only after 5 seconds, and playback stops.
    """

    async def resolve(
        self, host: str, port: int = 0, family: socket.AddressFamily = socket.AF_INET
    ) -> list[ResolveResult]:
        waiting: set[asyncio.Future[list[ResolveResult]]] = set()
        try:
            for _ in range(_DNS_TRIES):
                waiting.add(
                    asyncio.ensure_future(super().resolve(host, port, socket.AF_INET))
                )
                done, waiting = await asyncio.wait(
                    waiting,
                    timeout=_DNS_NEXT_TRY_SECONDS,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task in done:
                    if task.exception() is None:
                        return task.result()
                if done:
                    break
        finally:
            for task in waiting:
                task.cancel()
        # No IPv4 address: the usual way finds an IPv6 one, or says what is wrong.
        return await super().resolve(host, port, family)


# One per proxy, None being a direct connection. They keep connections and
# lookups for the next part, and no cookies: every request sends its account's.
_playback_sessions: dict[str | None, aiohttp.ClientSession] = {}


def _playback_session(proxy_url: str | None) -> aiohttp.ClientSession:
    session = _playback_sessions.get(proxy_url)
    if session is None or session.closed:
        socks = proxy_url and urlparse(proxy_url).scheme.lower().startswith("socks")
        connector = (
            ProxyConnector.from_url(
                proxy_url, keepalive_timeout=_PLAYBACK_KEEPALIVE_SECONDS
            )
            if proxy_url and socks
            else aiohttp.TCPConnector(
                resolver=_PlaybackResolver(),
                ttl_dns_cache=_PLAYBACK_DNS_CACHE_SECONDS,
                keepalive_timeout=_PLAYBACK_KEEPALIVE_SECONDS,
            )
        )
        session = _playback_sessions[proxy_url] = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(
                total=None, sock_read=_PLAYBACK_READ_TIMEOUT_SECONDS
            ),
            connector=connector,
            cookie_jar=aiohttp.DummyCookieJar(),
            trust_env=False,
        )
    return session


async def close_playback_sessions() -> None:
    """Close the connections kept for playback; for shutdown."""

    while _playback_sessions:
        _, session = _playback_sessions.popitem()
        await session.close()


class StreamInterruptedError(Exception):
    """The rest of a stream can't be fetched; its text never holds the link."""


_CONTENT_RANGE_RE = re.compile(r"bytes (\d+)-(\d+)/")


def _covered_bytes(resp: aiohttp.ClientResponse) -> tuple[int, int] | None:
    """The file's first and last byte in a response, None when it doesn't say."""
    if resp.headers.get("Content-Encoding", "identity") != "identity":
        return None
    if resp.status == 206:
        match = _CONTENT_RANGE_RE.match(resp.headers.get("Content-Range", ""))
        return (int(match[1]), int(match[2])) if match else None
    return (0, resp.content_length - 1) if resp.content_length else None


async def proxy_stream_url(
    url: str,
    site: str,
    backend_manager: BackendManager,
    auth_id: int | None = None,
    *,
    custom_cookies: str = "",
    allowed_domains: list[str] | None = None,
    playback: bool = False,
    range_header: str | None = None,
) -> StreamingResponse:
    """Stream a CDN URL using detached stored credentials and proxy settings.

    Reusable helper used by the ``/proxy`` endpoint and as a fallback when
    local files are not available on disk. This deliberately avoids opening a
    site API session in the control process.

    ``playback`` is for a player: a video runs for as long as it is watched, so
    only the connection and gaps in the data time out, and its size isn't
    limited. ``range_header`` is the browser's, for seeking.

    When nobody reads the stream for a while, a paused player for one, the
    site's connection is closed. Reading on fetches the rest from there.
    """
    validate_outbound_url(
        url,
        allowed_domains=allowed_domains or _DEFAULT_MEDIA_PROXY_ALLOWED_DOMAINS,
    )
    request_timeout_seconds = _env_float("USR_OUTBOUND_TIMEOUT_SECONDS", 120.0)
    max_proxy_bytes = (
        None
        if playback
        else _env_int("USR_MEDIA_PROXY_MAX_BYTES", 500 * 1024 * 1024)
    )

    # Check cache first. Entries are whole files, so a range skips it.
    use_cache = not custom_cookies and range_header is None
    cache_key = url
    cached = _proxy_cache.get(cache_key) if use_cache else None
    if cached is not None:
        content_type, data = cached
        return StreamingResponse(
            iter([data]),
            media_type=content_type,
            headers={"Cache-Control": "public, max-age=86400"},
        )

    candidate = _RemoteStreamCandidate(
        url=url,
        auth_id=auth_id,
        custom_cookies=custom_cookies,
    )
    request_context = await _resolve_remote_request_context(
        backend_manager,
        site,
        candidate,
    )
    headers: dict[str, str] = {}
    if request_context.cookie_header:
        headers["Cookie"] = request_context.cookie_header
    if request_context.authorization:
        headers["Authorization"] = request_context.authorization
    if request_context.user_agent:
        headers["User-Agent"] = request_context.user_agent

    proxy_url = request_context.proxy_url
    proxy_scheme = urlparse(proxy_url).scheme.lower() if proxy_url else ""
    request_proxy = proxy_url if proxy_scheme in {"http", "https"} else None
    if range_header:
        headers["Range"] = range_header
    if playback:
        # Byte positions must be the file's own, not a compressed copy's.
        headers["Accept-Encoding"] = "identity"
        request_timeout_seconds = _PLAYBACK_RESPONSE_TIMEOUT_SECONDS
        session = _playback_session(proxy_url)
    else:
        session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=request_timeout_seconds),
            connector=(
                ProxyConnector.from_url(proxy_url)
                if proxy_url and proxy_scheme.startswith("socks")
                else None
            ),
            trust_env=False,
        )

    async def end_session() -> None:
        if not playback:
            await session.close()

    async def send(headers: dict[str, str] = headers) -> aiohttp.ClientResponse:
        try:
            return await session.get(url, headers=headers, proxy=request_proxy)
        except aiohttp.ClientConnectionError:
            if not playback:
                raise
            # None of this response was sent to the player yet, so one more try
            # is safe.
            return await session.get(url, headers=headers, proxy=request_proxy)

    try:
        resp = await asyncio.wait_for(send(), timeout=request_timeout_seconds)
    except Exception:
        await end_session()
        raise

    if resp.status not in (200, 206):
        resp.close()
        await end_session()
        raise HTTPException(
            status_code=resp.status,
            detail=f"Upstream returned {resp.status}",
        )
    content_type = resp.content_type or "application/octet-stream"
    if (
        max_proxy_bytes is not None
        and resp.content_length
        and resp.content_length > max_proxy_bytes
    ):
        resp.close()
        await end_session()
        raise HTTPException(
            status_code=413,
            detail="Upstream response exceeds size limit",
        )

    cache_threshold = _proxy_cache.max_entry_bytes

    async def fetch_rest(first: int, last: int) -> aiohttp.ClientResponse:
        try:
            rest = await asyncio.wait_for(
                send({**headers, "Range": f"bytes={first}-{last}"}),
                timeout=request_timeout_seconds,
            )
        except (aiohttp.ClientError, TimeoutError) as exc:
            # Its text can hold the signed link.
            raise StreamInterruptedError(
                f"The site did not answer for the rest of a stream: {type(exc).__name__}"
            ) from None
        if (
            rest.status != 206
            or _covered_bytes(rest) != (first, last)
            or rest.headers.get("ETag") != resp.headers.get("ETag")
        ):
            rest.close()
            raise StreamInterruptedError(
                f"The site no longer serves the rest of a stream (status {rest.status})"
            )
        return rest

    async def _stream_remote() -> AsyncGenerator[bytes]:
        upstream = resp
        covered = _covered_bytes(resp)
        loop = asyncio.get_running_loop()
        let_go = False

        def let_site_go() -> None:
            nonlocal let_go
            # A response that arrived whole has given its connection back.
            if not upstream.closed:
                let_go = True
                upstream.close()

        try:
            chunks: list[bytes] | None = []
            total_bytes = 0
            while True:
                async for chunk in upstream.content.iter_chunked(65536):
                    chunk_bytes = bytes(chunk)
                    total_bytes += len(chunk_bytes)
                    if max_proxy_bytes is not None and total_bytes > max_proxy_bytes:
                        return
                    if chunks is not None:
                        if total_bytes <= cache_threshold:
                            chunks.append(chunk_bytes)
                        else:
                            chunks = None
                    idle = loop.call_later(_PLAYER_IDLE_SECONDS, let_site_go)
                    try:
                        yield chunk_bytes
                    finally:
                        idle.cancel()
                    if let_go:
                        break
                if not let_go:
                    break
                if covered is None:
                    raise StreamInterruptedError("A stream nobody read can't be resumed")
                first, last = covered[0] + total_bytes, covered[1]
                if first > last:
                    break
                upstream = await fetch_rest(first, last)
                let_go = False
            if use_cache and chunks is not None and total_bytes <= cache_threshold:
                _proxy_cache.put(cache_key, content_type, b"".join(chunks))
        finally:
            upstream.close()
            await end_session()

    passthrough_headers = {"Cache-Control": "public, max-age=86400"}
    for header_name in ("Accept-Ranges", "Content-Length", "Content-Range", "ETag"):
        value = resp.headers.get(header_name)
        if value:
            passthrough_headers[header_name] = value
    return StreamingResponse(
        _stream_remote(),
        status_code=resp.status,
        media_type=content_type,
        headers=passthrough_headers,
    )


@router.get("/proxy")
async def proxy_media(
    url: Annotated[str, Query(description="CDN URL to proxy")],
    backend_manager: Annotated[BackendManager, Depends(get_backend_manager)],
    site: Annotated[str, Query(description="Site name")] = "onlyfans",
    auth_id: Annotated[int | None, Query(description="Auth ID for proxy/session lookup")] = None,
) -> StreamingResponse:
    """Stream media content through the backend's authenticated session.

    This is needed when the auth account uses a proxy (SOCKS5, etc.) that
    the browser cannot use directly.  The backend fetches the CDN content
    using the auth's aiohttp session (which has the proxy connector) and
    streams it back to the browser.
    """
    if not url:
        raise HTTPException(status_code=400, detail="Invalid URL")

    config = get_config()
    allowed_domains = _DEFAULT_MEDIA_PROXY_ALLOWED_DOMAINS
    security_cfg = getattr(getattr(config, "settings", None), "security", None)
    configured_domains = (
        list(getattr(security_cfg, "media_proxy_allowed_domains", []))
        if security_cfg is not None
        else []
    )
    if configured_domains:
        allowed_domains = configured_domains
    validate_outbound_url(url, allowed_domains=allowed_domains, allow_private=False)

    return await proxy_stream_url(
        url,
        site,
        backend_manager,
        auth_id,
        allowed_domains=allowed_domains,
    )


# ---------------------------------------------------------------------------
# DRM browser playback – rewritten DASH manifest + segment/license proxies
# ---------------------------------------------------------------------------
#
# Chrome/Edge/Firefox ship the Widevine CDM and can play CENC DASH streams via
# EME (e.g. video.js + @videojs/contrib-eme). The browser cannot talk to
# OnlyFans' CDN or license server directly because:
#   * CDN segments require CloudFront-Key-Pair-Id/Policy/Signature cookies
#     that are IP-locked to the authed backend's outbound address;
#   * the Widevine license endpoint requires the authed OF session's headers.
#
# These three endpoints let the browser play DRM media through our backend:
#   GET  /media/drm/{site}/{media_id}/manifest.mpd
#   GET  /media/drm/{site}/{media_id}/segment/{filename}
#   POST /media/drm/{site}/{media_id}/license

_DRM_SEGMENT_FILENAME_RE = re.compile(r"^[A-Za-z0-9._-]+$")


def is_protected_file_name(name: str) -> bool:
    """Whether a manifest's file name is safe to add to the video's folder."""
    return _DRM_SEGMENT_FILENAME_RE.match(name) is not None


_MAX_DRM_LICENSE_BYTES = 64 * 1024  # Widevine challenges are small (< 10 KiB).


@dataclass(frozen=True)
class _DRMAccess:
    """An account to request a protected video with, and the content it sees it in."""

    auth_id: int | None
    content_type: str | None
    content_id: int | None


@dataclass(frozen=True)
class _DRMPlaybackContext:
    drm_media: DRMMedia
    cookies: str
    manifest_directory: str
    accesses: tuple[_DRMAccess, ...]


# The account a signature worked for: a player asks for one video many times.
_drm_accounts: OrderedDict[str, int | None] = OrderedDict()
_DRM_ACCOUNT_CACHE_MAX_ENTRIES = 1000


def load_drm_playback_context(
    site: str,
    media_id: int,
    site_db: BaseDatabaseManager | None = None,
) -> _DRMPlaybackContext:
    site_db = site_db or MultiSiteDatabaseManager().get_or_create_manager(site)

    with site_db.get_session() as session:
        stmt = (
            select(MediaModel)
            .where(MediaModel.id == media_id)
            .options(selectinload(MediaModel.drm_manifest))  # type: ignore[arg-type]
            .options(selectinload(MediaModel.media_urls))  # type: ignore[arg-type]
        )
        media = session.exec(stmt).first()
        if not media:
            raise HTTPException(status_code=404, detail="Media not found")

        drm_manifest = getattr(media, "drm_manifest", None)
        dash_manifest = (
            getattr(drm_manifest, "dash_manifest", None) if drm_manifest else None
        )
        dash_key_pair_id = (
            getattr(drm_manifest, "dash_key_pair_id", None) if drm_manifest else None
        )
        dash_policy = (
            getattr(drm_manifest, "dash_policy", None) if drm_manifest else None
        )
        dash_signature = (
            getattr(drm_manifest, "dash_signature", None) if drm_manifest else None
        )

        if not all((dash_manifest, dash_key_pair_id, dash_policy, dash_signature)):
            raise HTTPException(
                status_code=404, detail="Media has no usable DRM manifest"
            )

        if not _is_drm_policy_usable(dash_policy):
            raise HTTPException(
                status_code=410,
                detail="DRM policy is expired; refresh content metadata",
            )

        content_type, content_id = _primary_content_info(session, media.id)

        drm_media = DRMMedia(
            media_id=media.id,
            manifest_url=str(dash_manifest),
            key_pair_id=str(dash_key_pair_id),
            policy=str(dash_policy),
            signature=str(dash_signature),
            content_id=content_id if content_id is not None else 0,
            video_url=getattr(drm_manifest, "video_url", None),
            audio_url=getattr(drm_manifest, "audio_url", None),
            video_size=getattr(drm_manifest, "video_size", None),
            audio_size=getattr(drm_manifest, "audio_size", None),
            content_type=content_type,
        )

        performer_id = media.user_id
        # The account whose link is the current one; older rows don't say.
        fetched_by = next(
            (row.auth_id for row in media.media_urls if row.url and row.url == media.url),
            object(),
        )
        preferred = _DRMAccess(
            _preferred_media_auth_id(media), content_type, content_id
        )

    parsed = urlparse(str(dash_manifest))
    # The signature is only valid for the IP that fetched it.
    accesses = [
        _DRMAccess(source.auth_id, source.kind, source.content_id)
        for source in _content_sources(site, media_id, performer_id, site_db)
    ]
    if not accesses or preferred.auth_id is not None:
        accesses.append(preferred)
    known = _drm_accounts.get(str(dash_signature), fetched_by)
    accesses.sort(key=lambda access: access.auth_id != known)

    return _DRMPlaybackContext(
        drm_media=drm_media,
        cookies=drm_media.get_cookies(),
        manifest_directory=parsed._replace(
            path=parsed.path.rsplit("/", 1)[0] + "/", query=""
        ).geturl(),
        accesses=tuple(dict.fromkeys(accesses)),
    )


async def _load_drm_playback_context(
    site: str,
    media_id: int,
) -> _DRMPlaybackContext:
    return await asyncio.to_thread(
        load_drm_playback_context,
        site,
        media_id,
    )


def _rewrite_dash_manifest(manifest_xml: str, segment_base: str) -> str:
    """Rewrite ``<BaseURL>`` elements to point at our segment proxy.

    Segments in OnlyFans DASH manifests are relative filenames (e.g.
    ``0ibvf8g1wqq8yyo2hed3s_source.mp4``). Rewriting them to the proxy path
    keeps path-traversal impossible (see ``_DRM_SEGMENT_FILENAME_RE``).
    """

    def _replace(match: re.Match[str]) -> str:
        original = match.group(1).strip()
        # Only rewrite already-basename relative URLs. Anything with a slash or
        # a URL scheme is left alone so the proxy never fetches an unexpected
        # path on behalf of the client.
        bare = original.split("?", 1)[0]
        if "/" in bare or not is_protected_file_name(bare):
            return match.group(0)
        return f"<BaseURL>{segment_base}{bare}</BaseURL>"

    return re.sub(r"<BaseURL>([^<]+)</BaseURL>", _replace, manifest_xml)


async def _fetch_via_auth(
    url: str,
    *,
    site: str,
    backend_manager: BackendManager,
    auth_id: int | None,
    method: str = "GET",
    data: bytes | None = None,
) -> Any:
    """Thin wrapper around the authed session's ``request`` for DRM licences."""
    auth = await backend_manager.get_authed_session(site, auth_id)
    auth_session = getattr(auth, "auth_session", None)
    if auth_session is None:
        raise HTTPException(
            status_code=502, detail="No authenticated session available"
        )

    kwargs: dict[str, Any] = {"method": method}
    if data is not None:
        kwargs["data"] = data

    try:
        response = await asyncio.wait_for(
            auth_session.request(url, **kwargs),
            timeout=_env_float("USR_OUTBOUND_TIMEOUT_SECONDS", 120.0),
        )
    except TimeoutError as exc:
        raise HTTPException(
            status_code=504, detail="Upstream DRM request timed out"
        ) from exc
    if response is None:
        raise HTTPException(status_code=502, detail="Upstream returned no response")
    return response


async def _open_drm_file(
    ctx: _DRMPlaybackContext,
    url: str,
    *,
    media_id: int,
    site: str,
    backend_manager: BackendManager,
    range_header: str | None = None,
) -> StreamingResponse:
    """Stream a manifest or segment through the account its signature is for."""

    status = 502
    for auth_id in dict.fromkeys(access.auth_id for access in ctx.accesses):
        try:
            response = await proxy_stream_url(
                url,
                site,
                backend_manager,
                auth_id,
                custom_cookies=ctx.cookies,
                playback=True,
                range_header=range_header,
            )
        except HTTPException as exc:
            status, reason = exc.status_code, f"status {exc.status_code}"
        except Exception as exc:  # noqa: BLE001 - its text can hold the signed URL
            reason = type(exc).__name__
        else:
            _drm_accounts[ctx.drm_media.signature] = auth_id
            _drm_accounts.move_to_end(ctx.drm_media.signature)
            while len(_drm_accounts) > _DRM_ACCOUNT_CACHE_MAX_ENTRIES:
                _drm_accounts.popitem(last=False)
            # The links expire, so nothing may be kept.
            response.headers["Cache-Control"] = "no-store"
            return response
        # Links are signed: log the account, never the URL.
        logger.warning(
            "Requesting protected media %d through account %s failed: %s",
            media_id,
            auth_id,
            reason,
        )
    raise HTTPException(status_code=502, detail=f"The site answered with {status}")


@router.get("/drm/{site_name}/{media_id}/manifest.mpd")
async def get_drm_manifest(
    site_name: str,
    media_id: int,
    request: Request,
    backend_manager: Annotated[BackendManager, Depends(get_backend_manager)],
) -> Response:
    """Return a rewritten DASH manifest safe for browser playback.

    The original manifest's ``<BaseURL>`` entries are replaced with URLs that
    go through the segment proxy so the browser never talks to the CDN
    directly.
    """
    site = _normalized_site(site_name)
    ctx = await _load_drm_playback_context(site, media_id)

    response = await _open_drm_file(
        ctx,
        ctx.drm_media.manifest_url,
        media_id=media_id,
        site=site,
        backend_manager=backend_manager,
    )
    manifest_text = b"".join(
        [bytes(cast(Any, chunk)) async for chunk in response.body_iterator]
    ).decode()

    # Segments are served at ``segment/{filename}`` relative to this endpoint,
    # so a relative BaseURL keeps the proxy path opaque to the client and
    # avoids depending on the externally visible origin.
    segment_base = "segment/"
    rewritten = _rewrite_dash_manifest(manifest_text, segment_base)

    return Response(
        content=rewritten,
        media_type="application/dash+xml",
        headers={
            "Cache-Control": "no-store",
            # MPDs live under a time-limited CloudFront policy; clients should
            # re-fetch through us if playback pauses long enough to expire.
            "X-Content-Type-Options": "nosniff",
        },
    )


@router.get(
    "/drm/{site_name}/{media_id}/segment/{filename}",
    name="proxy_drm_segment",
)
async def proxy_drm_segment(
    site_name: str,
    media_id: int,
    filename: str,
    request: Request,
    backend_manager: Annotated[BackendManager, Depends(get_backend_manager)],
) -> StreamingResponse:
    """Proxy a DRM media segment (encrypted MP4 range) through the auth session."""
    if not is_protected_file_name(filename):
        raise HTTPException(status_code=400, detail="Invalid segment filename")

    site = _normalized_site(site_name)
    ctx = await _load_drm_playback_context(site, media_id)
    return await _open_drm_file(
        ctx,
        ctx.manifest_directory + filename,
        media_id=media_id,
        site=site,
        backend_manager=backend_manager,
        range_header=request.headers.get("range"),
    )


_frame_tasks: set[asyncio.Task[None]] = set()


async def _make_protected_thumbnail(
    access: _DRMAccess,
    *,
    site: str,
    media_id: int,
    thumbnails_dir: Path,
    backend_manager: BackendManager,
) -> None:
    """Give a protected video that is being played a thumbnail, if it has none."""

    cache_key = f"{site}:{media_id}"
    try:
        if get_remote_thumbnail_path(cache_key, thumbnails_dir).exists():
            return
        context = await asyncio.to_thread(
            _get_site_media_resolution_context, site, media_id
        )

        def has_file() -> bool:
            return any(Path(row.filepath).is_file() for row in context.media.filepaths)

        # A file on disk has its own thumbnail.
        if await asyncio.to_thread(has_file):
            return
        if await _save_site_thumbnail(
            context.media,
            site=site,
            media_id=media_id,
            thumbnails_dir=thumbnails_dir,
            backend_manager=backend_manager,
        ):
            return
        if not await asyncio.to_thread(
            claim_protected_thumbnail, cache_key, thumbnails_dir
        ):
            return
        result = await backend_manager.submit_worker_api_command(
            site,
            "protected_frame",
            {
                "media_id": media_id,
                "content_type": access.content_type,
                "content_id": access.content_id,
            },
            access.auth_id,
        )
        if not result.success:
            logger.warning(
                "No thumbnail for protected media %d: %s", media_id, result.message
            )
            return
        picture = base64.b64decode((result.payload or {})["png_base64"])
        await asyncio.to_thread(
            save_remote_thumbnail, picture, cache_key, thumbnails_dir
        )
        _remote_thumbnail_failures.pop(cache_key, None)
        await asyncio.to_thread(release_protected_thumbnail, cache_key, thumbnails_dir)
    except Exception as exc:  # noqa: BLE001 - its text can hold a signed URL
        logger.warning(
            "No thumbnail for protected media %d: %s", media_id, type(exc).__name__
        )


@router.post("/drm/{site_name}/{media_id}/license")
async def proxy_drm_license(
    site_name: str,
    media_id: int,
    request: Request,
    config: Annotated[UltimaScraperCollectionConfig, Depends(get_config)],
    backend_manager: Annotated[BackendManager, Depends(get_backend_manager)],
) -> Response:
    """Forward a Widevine license challenge from the browser CDM to OF."""
    site = _normalized_site(site_name)
    ctx = await _load_drm_playback_context(site, media_id)
    accesses = [
        access
        for access in ctx.accesses
        if access.content_id is not None and access.content_type
    ]
    if not accesses:
        raise HTTPException(
            status_code=409,
            detail="Media is missing content association required for license",
        )

    challenge = await request.body()
    if not challenge:
        raise HTTPException(status_code=400, detail="Missing license challenge body")
    if len(challenge) > _MAX_DRM_LICENSE_BYTES:
        raise HTTPException(status_code=413, detail="License challenge too large")

    status = 0
    response: Any = None
    for access in accesses:
        response = await _fetch_via_auth(
            APIRoutes().drm_resolver(media_id, access.content_type, access.content_id),
            site=site,
            backend_manager=backend_manager,
            auth_id=access.auth_id,
            method="POST",
            data=challenge,
        )
        status = int(getattr(response, "status", 0) or 0)
        if status == 200:
            task = asyncio.create_task(
                _make_protected_thumbnail(
                    access,
                    site=site,
                    media_id=media_id,
                    thumbnails_dir=_thumbnails_directory(config),
                    backend_manager=backend_manager,
                )
            )
            _frame_tasks.add(task)
            task.add_done_callback(_frame_tasks.discard)
            break
        logger.warning(
            "Licence for protected media %d through account %s failed with status %d",
            media_id,
            access.auth_id,
            status,
        )
    if status != 200:
        raise HTTPException(
            status_code=502, detail=f"Upstream license returned {status}"
        )
    body = await response.read()
    return Response(
        content=bytes(body),
        media_type="application/octet-stream",
        headers={"Cache-Control": "no-store"},
    )
