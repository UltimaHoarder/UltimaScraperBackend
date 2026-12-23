"""Gofile over its REST API.

Accounts are tokens. A guest account comes from ``POST /accounts`` and needs
no mail; the user's own account is its API token from the profile page.
Gofile has no path API, so folder ids are kept by path in the part's state.
Storage is whatever the account reports: ``statsCurrent.storage`` used and
``subscriptionLimitStorage`` as the limit when the tier has one.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import aiohttp

from ..tempmail import Mailbox
from .base import (
    AccountCredentials,
    AccountFull,
    CreatedAccount,
    PartSession,
    ProgressCallback,
    ProviderError,
    Quota,
    RemoteFile,
    split_remote,
)

API = "https://api.gofile.io"
UPLOAD_URL = "https://upload.gofile.io/uploadfile"
CHUNK = 1024 * 1024
RATE_LIMIT_SLEEP = 5.0
RETRIES = 4


def _headers(credentials: AccountCredentials) -> dict[str, str]:
    if not credentials.token:
        raise ProviderError("This Gofile account has no token")
    return {"Authorization": f"Bearer {credentials.token}"}


async def _call(
    http: aiohttp.ClientSession,
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    json: Any = None,
) -> dict[str, Any]:
    for attempt in range(RETRIES):
        async with http.request(method, url, headers=headers, json=json) as response:
            if response.status in {429, 500, 502, 503, 504}:
                if attempt + 1 < RETRIES:
                    await asyncio.sleep(RATE_LIMIT_SLEEP * (attempt + 1))
                    continue
            payload = await response.json(content_type=None)
        status = str(payload.get("status", ""))
        if status == "ok":
            return payload.get("data") or {}
        if status == "error-rateLimit" and attempt + 1 < RETRIES:
            await asyncio.sleep(RATE_LIMIT_SLEEP)
            continue
        if "storage" in status.lower() or "limit" in status.lower():
            raise AccountFull(f"Gofile: {status}")
        raise ProviderError(f"Gofile {method} {url.removeprefix(API)}: {status or payload}")
    raise ProviderError(f"Gofile kept rate limiting {url}")


async def _file_body(path: Path, on_progress: ProgressCallback | None) -> AsyncIterator[bytes]:
    sent = 0
    with path.open("rb") as handle:
        while chunk := await asyncio.to_thread(handle.read, CHUNK):
            sent += len(chunk)
            if on_progress is not None:
                on_progress(sent)
            yield chunk


class GofileProvider:
    name = "gofile"
    label = "Gofile"
    default_quota: int | None = None
    supports_auto_accounts = True
    requires_mailbox = False
    supports_folder_links = True

    def available(self) -> bool:
        return True

    async def create_account(
        self, http: aiohttp.ClientSession, mailbox: Mailbox | None
    ) -> CreatedAccount:
        data = await _call(http, "POST", f"{API}/accounts")
        token = data.get("token")
        if not token:
            raise ProviderError("Gofile created no account token")
        credentials = AccountCredentials(token=str(token), remote_account_id=data.get("id"))
        return CreatedAccount(credentials=credentials, mailbox=mailbox)

    async def _account(self, http: aiohttp.ClientSession, credentials: AccountCredentials) -> dict[str, Any]:
        headers = _headers(credentials)
        account_id = credentials.remote_account_id
        if not account_id:
            account_id = (await _call(http, "GET", f"{API}/accounts/getid", headers=headers)).get("id")
            credentials.remote_account_id = account_id
        return await _call(http, "GET", f"{API}/accounts/{account_id}", headers=headers)

    async def quota(self, http: aiohttp.ClientSession, credentials: AccountCredentials) -> Quota:
        data = await self._account(http, credentials)
        stats = data.get("statsCurrent") or {}
        limit = int(data.get("subscriptionLimitStorage") or 0)
        return Quota(limit or None, int(stats.get("storage") or 0))

    async def _root(self, http: aiohttp.ClientSession, session: PartSession) -> str:
        root = session.state.get("root_folder")
        if not root:
            root = (await self._account(http, session.credentials)).get("rootFolder")
            if not root:
                raise ProviderError("Gofile account has no root folder")
            session.state["root_folder"] = root
        return str(root)

    async def _folder_id(self, http: aiohttp.ClientSession, session: PartSession, path: str) -> str:
        folders: dict[str, dict[str, str]] = session.state.setdefault("folders", {})
        parent = await self._root(http, session)
        current = ""
        for segment in split_remote(path):
            current = f"{current}/{segment}"
            known = folders.get(current)
            if known is None:
                data = await _call(
                    http,
                    "POST",
                    f"{API}/contents/createFolder",
                    headers=_headers(session.credentials),
                    json={"parentFolderId": parent, "folderName": segment},
                )
                known = {"id": str(data["id"]), "code": str(data.get("code") or "")}
                folders[current] = known
            parent = known["id"]
        return parent

    async def ensure_folder(
        self, http: aiohttp.ClientSession, session: PartSession, path: str
    ) -> None:
        await self._folder_id(http, session, path)

    async def upload_file(
        self,
        http: aiohttp.ClientSession,
        session: PartSession,
        local_path: Path,
        remote_dir: str,
        remote_name: str,
        on_progress: ProgressCallback | None = None,
    ) -> str | None:
        folder_id = await self._folder_id(http, session, remote_dir)
        form = aiohttp.FormData()
        form.add_field("folderId", folder_id)
        form.add_field(
            "file",
            _file_body(local_path, on_progress),
            filename=remote_name,
            content_type="application/octet-stream",
        )
        timeout = aiohttp.ClientTimeout(total=None, sock_read=600)
        async with http.post(
            UPLOAD_URL, data=form, headers=_headers(session.credentials), timeout=timeout
        ) as response:
            payload = await response.json(content_type=None)
        status = str(payload.get("status", ""))
        if status != "ok":
            if "storage" in status.lower() or "limit" in status.lower():
                raise AccountFull(f"Gofile: {status}")
            raise ProviderError(f"Gofile upload of {remote_name}: {status or payload}")
        data = payload.get("data") or {}
        return str(data["id"]) if data.get("id") else None

    async def delete_part(
        self, http: aiohttp.ClientSession, session: PartSession, files: list[str], root: str
    ) -> tuple[int, int]:
        """Delete the folders this part made, and with them its files.

        Every folder in the part's state was created by the part (Gofile
        has no path lookup, so a part never reuses another's folders), so
        removing the top ones removes exactly what the part uploaded."""
        folders: dict[str, dict[str, str]] = session.state.get("folders") or {}
        top = [
            info["id"]
            for path, info in folders.items()
            if path.rsplit("/", 1)[0] not in folders
        ]
        if not top:
            return 0, 0
        try:
            await _call(
                http,
                "DELETE",
                f"{API}/contents/",
                headers=_headers(session.credentials),
                json={"contentsId": ",".join(top)},
            )
        except ProviderError as exc:
            if "notFound" not in str(exc):
                raise
        return len(files), len(folders)

    async def delete_files(
        self, http: aiohttp.ClientSession, session: PartSession, files: list[RemoteFile]
    ) -> int:
        """Delete files by the ids their uploads returned (Gofile has no path lookup)."""
        ids = [f.id for f in files if f.id]
        if not ids:
            return 0
        try:
            await _call(
                http,
                "DELETE",
                f"{API}/contents/",
                headers=_headers(session.credentials),
                json={"contentsId": ",".join(ids)},
            )
        except ProviderError as exc:
            if "notFound" not in str(exc):
                raise
        return len(ids)

    async def share_link(
        self, http: aiohttp.ClientSession, session: PartSession, path: str
    ) -> str | None:
        folder_id = await self._folder_id(http, session, path)
        await _call(
            http,
            "PUT",
            f"{API}/contents/{folder_id}/update",
            headers=_headers(session.credentials),
            json={"attribute": "public", "attributeValue": True},
        )
        code = session.state["folders"].get("/" + "/".join(split_remote(path)), {}).get("code")
        return f"https://gofile.io/d/{code}" if code else None
