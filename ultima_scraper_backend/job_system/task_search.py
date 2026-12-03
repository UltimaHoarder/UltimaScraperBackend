"""Free-text task search shared by every task page source.

A search term matches a task when it appears, ignoring case, in any of the
task's identifying or explanatory fields: task and job IDs, the performer's
username or user ID, the site, the task type, and the message or error text.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .models import Task

TASK_SEARCH_MAX_LENGTH = 200

# Payload keys that name the performer a task works on.
PERFORMER_PAYLOAD_KEYS = ("user_id", "username", "user_username", "performer")


def normalize_task_search(search: str | None) -> str | None:
    """Return the lower-case needle for a search box value, or None for no search.

    Surrounding whitespace and a leading "@" (as in "@performer") are dropped,
    and inner whitespace runs collapse to one space.
    """
    if search is None:
        return None
    needle = " ".join(search.split())[:TASK_SEARCH_MAX_LENGTH].lstrip("@").strip()
    return needle.lower() or None


def search_values_match(needle: str | None, values: Iterable[object]) -> bool:
    """True when there is no needle or it occurs in any of the values."""
    if needle is None:
        return True
    for value in values:
        if value is None or value == "":
            continue
        if isinstance(value, (list, tuple)):
            if search_values_match(needle, value):
                return True
            continue
        if needle in str(value).lower():
            return True
    return False


def payload_search_values(payload: object) -> list[object]:
    """The performer fields of a task payload, whatever shape it has."""
    if payload is None:
        return []
    if isinstance(payload, Mapping):
        mapping: Mapping[str, Any] = payload
    elif hasattr(payload, "model_dump"):
        try:
            mapping = payload.model_dump()
        except Exception:
            return []
    else:
        mapping = {key: getattr(payload, key, None) for key in PERFORMER_PAYLOAD_KEYS}
    return [mapping.get(key) for key in PERFORMER_PAYLOAD_KEYS]


def task_search_values(task: Task) -> list[object]:
    """The searchable fields of a stored task."""
    values: list[object] = [
        task.task_id,
        task.job_id,
        task.user_id,
        task.user_username,
        task.site_name,
        getattr(task.task_type, "value", task.task_type),
        task.content_type,
        task.worker_id,
        *payload_search_values(task.payload),
    ]
    if task.result is not None:
        values.append(task.result.message)
        values.append(list(task.result.errors or []))
    return values


def task_matches_search(task: Task, needle: str | None) -> bool:
    """True when a stored task matches an already-normalized needle."""
    return needle is None or search_values_match(needle, task_search_values(task))
