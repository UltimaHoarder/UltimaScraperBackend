"""Take one picture out of a protected video, for its thumbnail.

The worker asks the site for the video's key, downloads the start of the
smallest quality and decrypts one frame. Only the picture leaves the worker:
the key and the signed links stay out of the task, its result and the log.
"""

from __future__ import annotations

import asyncio
import base64
import tempfile
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ...database.usr_factory import create_usr_database_manager
from ...helpers.thumbnails import get_or_create_remote_thumbnail

if TYPE_CHECKING:
    from ultima_scraper_api import auth_types

    from ..models import TaskRunContext

# The smallest quality is about 50 KB a second; this holds the first second of any.
_START_BYTES = 2 * 1024 * 1024
_FRAME_TIMEOUT_SECONDS = 60.0


def _elements(parent: Mapping[str, Any], name: str) -> list[Mapping[str, Any]]:
    """xmltodict yields a dict for one child element and a list for several."""
    value: Any = parent.get(name)
    if value is None:
        return []
    return value if isinstance(value, list) else [value]


def _key_ids(*elements: Mapping[str, Any]) -> Iterator[str]:
    for element in elements:
        for protection in _elements(element, "ContentProtection"):
            if key_id := protection.get("@cenc:default_KID"):
                yield str(key_id).replace("-", "").lower()


def smallest_video(manifest: Mapping[str, Any], key_id: str) -> str | None:
    """The file name of the smallest quality that the key opens."""
    found: list[tuple[int, str]] = []
    for period in _elements(manifest["MPD"], "Period"):
        for track in _elements(period, "AdaptationSet"):
            for quality in _elements(track, "Representation"):
                mime = str(quality.get("@mimeType") or track.get("@mimeType") or "")
                link: Any = quality.get("BaseURL")
                name = str(link.get("#text", "") if isinstance(link, dict) else link or "")
                key_ids = set(_key_ids(track, quality))
                if (
                    mime.startswith("video/")
                    and name
                    # A wrong key would give a picture of noise.
                    and (not key_ids or key_id.lower() in key_ids)
                ):
                    found.append((int(quality.get("@height") or 0), name.split("?", 1)[0]))
    return min(found)[1] if found else None


def _picture(video: Path, key: str) -> bytes | None:
    # A second in, like other thumbnails, or the first frame of a shorter video.
    for skip_ahead in (True, False):
        picture = get_or_create_remote_thumbnail(
            str(video), "frame", video.parent, is_video=skip_ahead, decryption_key=key
        )
        if picture is not None:
            return picture.read_bytes()
    return None


def _load_playback(site: str, media_id: int) -> Any:
    from ...api.routes.media import load_drm_playback_context

    # Workers may only read, and the API's shared connections can also write.
    database = create_usr_database_manager(site=site, read_only=True)
    try:
        return load_drm_playback_context(site, media_id, database)
    finally:
        database.disconnect()


async def protected_frame(
    authed: auth_types, context: TaskRunContext, args: dict[str, Any]
) -> dict[str, Any]:
    """Return a small PNG of the video; asks the site for one licence."""
    from ...api.routes.media import is_protected_file_name

    drm: Any = getattr(authed, "drm", None)
    if drm is None:
        raise RuntimeError("This account can't open protected videos")
    site = str(context.site or "").strip().lower()
    playback = await asyncio.to_thread(_load_playback, site, int(args["media_id"]))
    media = playback.drm_media
    media.content_type = str(args["content_type"])
    media.content_id = int(args["content_id"])

    async with asyncio.timeout(_FRAME_TIMEOUT_SECONDS):
        manifest = await drm.get_manifest(media)
        _video, _audio, pair = await drm.resolve_drm(media)
        key_id, _, key = pair.partition(":")
        name = smallest_video(manifest, key_id)
        if name is None or not is_protected_file_name(name):
            raise RuntimeError("The manifest has no video this key opens")
        response = await authed.get_requester().request(
            playback.manifest_directory + name,
            premade_settings="",
            custom_cookies=playback.cookies,
            range_header={"Range": f"bytes=0-{_START_BYTES - 1}"},
        )
        if response is None:
            raise RuntimeError("The site sent no video")
        try:
            if response.status not in (200, 206):
                raise RuntimeError(f"The site answered with {response.status}")
            start = bytearray()
            async for chunk in response.content.iter_chunked(65536):
                start += chunk
                if len(start) >= _START_BYTES:
                    break
        finally:
            response.close()

    with tempfile.TemporaryDirectory(prefix="usr-frame-") as directory:
        video = Path(directory) / "start.mp4"
        video.write_bytes(start)
        picture = await asyncio.to_thread(_picture, video, key)
    if picture is None:
        raise RuntimeError("No picture could be read from the video")
    return {"png_base64": base64.b64encode(picture).decode("ascii")}
