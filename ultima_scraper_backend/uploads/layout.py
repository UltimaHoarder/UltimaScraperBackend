"""Where each file lands on the host: the directory format, rendered per file.

The tokens are the download formats' (``{site_name}``, ``{first_username_letter}``,
``{user_username}``, ``{content_type}``, ``{content_value}``, ``{media_type}``,
...) rendered by the same :class:`PathFormatter`, plus ``{part}`` for the part
number. Files keep their names on disk.
"""

from __future__ import annotations

import re
from datetime import datetime

from ..sites import site_title
from ..job_system.path_formatter import LEGACY_FORMAT_TOKENS, PathFormatter, invalid_format_tokens

DEFAULT_DIRECTORY_FORMAT = (
    "{site_name}/{first_username_letter}/{user_username}/{content_type}/{content_value}/{media_type}"
)
PART_TOKEN = "{part}"
# Tokens a file of an upload can fill; the rest of the download tokens
# (content text, filenames) do not apply to whole folders.
UPLOAD_TOKENS = (
    "site_name",
    "user_id",
    "user_username",
    "first_username_letter",
    "first_letter",
    "first_id_digit",
    "content_type",
    "content_value",
    "media_type",
    "part",
)
_UNSAFE = re.compile(r'[<>:"\\|?*\x00-\x1f]')
_TOKEN = re.compile(r"\{([^}]*)\}")


def validate_format(template: str) -> list[str]:
    """Problems with a directory format, empty when it is usable."""
    problems: list[str] = []
    bad = [token for token in invalid_format_tokens(template.replace(PART_TOKEN, "")) if token]
    if bad:
        problems.append(f"Unknown tokens: {', '.join('{' + t + '}' for t in bad)}")
    not_folder = sorted(
        {LEGACY_FORMAT_TOKENS.get(t, t) for t in _TOKEN.findall(template)} - set(UPLOAD_TOKENS)
    )
    if not_folder and not bad:
        problems.append(
            f"Tokens that differ per file cannot name folders: {', '.join('{' + t + '}' for t in not_folder)}"
        )
    if template.startswith("/") or ".." in template.split("/"):
        problems.append("The format must be a relative path without ..")
    return problems


def site_label(site: str) -> str:
    return site_title(site.lower())


def render_directory(
    template: str,
    *,
    site: str,
    user_id: int,
    username: str,
    content_type: str,
    content_value: str,
    media_type: str,
    part: int,
    created_at: datetime | None = None,
) -> str:
    # Folder names as downloads write them: content types keep their casing
    # (MassMessages), paid/free and media types start upper case, archived
    # posts sit under Archived/Posts.
    first = (username[:1] or "0").upper()
    values = {
        "site_name": site_label(site),
        "user_id": str(user_id),
        "user_username": username,
        "first_username_letter": first,
        "first_letter": first,
        "first_id_digit": str(user_id)[:1] or "0",
        "content_type": "Archived/Posts" if content_type == "ArchivedPosts" else content_type,
        "content_value": content_value[:1].upper() + content_value[1:],
        "media_type": media_type[:1].upper() + media_type[1:],
        "part": str(part),
    }

    def substitute(match: re.Match[str]) -> str:
        token = LEGACY_FORMAT_TOKENS.get(match.group(1), match.group(1))
        if token not in values:
            raise ValueError(f"Unknown format attribute: {match.group(1)}")
        return values[token]

    rendered = _TOKEN.sub(substitute, template)
    segments = [_UNSAFE.sub("_", segment).strip(" .") for segment in rendered.split("/")]
    return "/".join(segment for segment in segments if segment)


def share_root(template: str, **values: object) -> str:
    """The folder to share for a part: up to and including the performer's."""
    user_format = PathFormatter(template.replace(PART_TOKEN, "{part}"), "").get_user_directory_format()
    if not user_format:
        first = template.split("/", 1)[0]
        user_format = first
    # Render with neutral values for tokens below the performer folder.
    return render_directory(
        str(user_format),
        site=str(values["site"]),
        user_id=int(values["user_id"]),  # type: ignore[call-overload]
        username=str(values["username"]),
        content_type="Posts",
        content_value="Free",
        media_type="images",
        part=int(values["part"]),  # type: ignore[call-overload]
    )
