"""What every file host client offers the upload runner."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

import aiohttp

from ..tempmail import Mailbox

ProgressCallback = Callable[[int], None]


class ProviderError(RuntimeError):
    """The host refused or failed a request."""


class AccountFull(ProviderError):
    """The account has no room left for the file."""


class CaptchaRequired(ProviderError):
    """The host wants a human check before it creates an account."""


@dataclass(slots=True)
class AccountCredentials:
    email: str | None = None
    password: str | None = None
    token: str | None = None
    remote_account_id: str | None = None


@dataclass(slots=True)
class Quota:
    """Bytes the host reports. ``total`` None means no fixed limit."""

    total: int | None
    used: int


@dataclass(slots=True)
class CreatedAccount:
    credentials: AccountCredentials
    mailbox: Mailbox | None = None
    quota: Quota | None = None


@dataclass(slots=True)
class PartSession:
    """One part's connection to its account while it uploads.

    ``state`` is persisted with the part (folder ids by path for Gofile) so a
    resumed part reuses what it already created. ``local`` holds ephemeral
    per-run state (such as a megacmd daemon directory) that is never persisted.
    """

    credentials: AccountCredentials
    state: dict[str, Any] = field(default_factory=dict)
    local: dict[str, Any] = field(default_factory=dict, repr=False)


class UploadProvider(Protocol):
    name: str
    label: str
    # Free space a new account gets, for planning parts on accounts that do
    # not exist yet. None: the host sets no fixed limit.
    default_quota: int | None
    supports_auto_accounts: bool
    requires_mailbox: bool
    supports_folder_links: bool

    def available(self) -> bool: ...

    async def create_account(
        self, http: aiohttp.ClientSession, mailbox: Mailbox | None
    ) -> CreatedAccount: ...

    async def quota(self, http: aiohttp.ClientSession, credentials: AccountCredentials) -> Quota: ...

    async def ensure_folder(
        self, http: aiohttp.ClientSession, session: PartSession, path: str
    ) -> None: ...

    async def upload_file(
        self,
        http: aiohttp.ClientSession,
        session: PartSession,
        local_path: Path,
        remote_dir: str,
        remote_name: str,
        on_progress: ProgressCallback | None = None,
    ) -> str | None:
        """Upload one file; returns the host's id for it where it has one."""
        ...

    async def share_link(
        self, http: aiohttp.ClientSession, session: PartSession, path: str
    ) -> str | None: ...

    async def delete_part(
        self, http: aiohttp.ClientSession, session: PartSession, files: list[str], root: str
    ) -> tuple[int, int]:
        """Delete what the part uploaded; (files, folders) removed."""
        ...

    async def delete_files(
        self, http: aiohttp.ClientSession, session: PartSession, files: list[RemoteFile]
    ) -> int:
        """Delete single files (path, and the id upload_file returned); gone ones are skipped."""
        ...


@dataclass(slots=True)
class RemoteFile:
    path: str
    id: str | None = None


def split_remote(path: str) -> list[str]:
    return [segment for segment in path.replace("\\", "/").split("/") if segment]
