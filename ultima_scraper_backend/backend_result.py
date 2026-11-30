"""The canonical result type for backend actions."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(slots=True)
class BackendResult:
    """Canonical response for backend actions."""

    success: bool
    message: str
    payload: dict[str, Any] | None = None
