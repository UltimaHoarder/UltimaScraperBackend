"""Temporary mailboxes for verifying auto-created upload accounts.

Each provider creates an inbox and lists the mail in it. ``private`` says
whether only the holder of the inbox's credentials can read it: on a public
inbox anyone who guesses the address can read the verification mail, and later
any password-reset mail for the account.
"""

from __future__ import annotations

import asyncio
import os
import re
import secrets
import string
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from urllib.parse import urlsplit
from typing import Any, Protocol

import aiohttp

DEFAULT_PROVIDER = "mailtm"


class TempMailError(RuntimeError):
    """The temporary mail service refused or failed a request."""


@dataclass(slots=True)
class Mailbox:
    provider: str
    address: str
    credentials: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class MailMessage:
    id: str
    sender: str
    subject: str
    text: str
    html: str


class TempMailProvider(Protocol):
    name: str
    label: str
    private: bool

    async def create(self, http: aiohttp.ClientSession) -> Mailbox: ...

    async def messages(self, http: aiohttp.ClientSession, mailbox: Mailbox) -> list[MailMessage]: ...


def _random_local_part(length: int = 12) -> str:
    alphabet = string.ascii_lowercase + string.digits
    return secrets.choice(string.ascii_lowercase) + "".join(
        secrets.choice(alphabet) for _ in range(length - 1)
    )


async def _json(response: aiohttp.ClientResponse) -> Any:
    if response.status == 429:
        raise TempMailError(f"{response.url.host} rate limited the request")
    if response.status >= 400:
        body = (await response.text())[:300]
        raise TempMailError(f"{response.url.host} answered {response.status}: {body}")
    return await response.json(content_type=None)


# Seconds between requests to one service from this process: mail.tm allows
# 8 a second, Catchmail and GrabMail about 1.
_MIN_INTERVAL = {"api.mail.tm": 0.25, "api.catchmail.io": 1.1, "grabmail.io": 1.1}
DEFAULT_INTERVAL = 0.2
RATE_RETRIES = 6
MAX_BACKOFF = 60.0
_pacing: dict[tuple[int, str], tuple[asyncio.Lock, list[float]]] = {}


async def _pace(host: str) -> None:
    """Space this process's requests to ``host`` so many accounts at once queue up."""
    key = (id(asyncio.get_running_loop()), host)
    lock, last = _pacing.setdefault(key, (asyncio.Lock(), [0.0]))
    async with lock:
        wait = _MIN_INTERVAL.get(host, DEFAULT_INTERVAL) - (time.monotonic() - last[0])
        if wait > 0:
            await asyncio.sleep(wait)
        last[0] = time.monotonic()


def _retry_after(response: aiohttp.ClientResponse, attempt: int) -> float:
    try:
        stated = float(response.headers.get("Retry-After", ""))
    except ValueError:
        stated = 0.0
    return min(MAX_BACKOFF, stated if stated > 0 else 2.0 ** (attempt + 1))


async def _request(http: aiohttp.ClientSession, method: str, url: str, **kwargs: Any) -> Any:
    """One JSON request, paced per service and retried when rate limited."""
    host = urlsplit(url).hostname or ""
    for attempt in range(RATE_RETRIES):
        await _pace(host)
        async with http.request(method, url, **kwargs) as response:
            if response.status == 429 and attempt + 1 < RATE_RETRIES:
                delay = _retry_after(response, attempt)
            else:
                return await _json(response)
        await asyncio.sleep(delay)
    raise TempMailError(f"{host} kept rate limiting")


def _members(value: Any) -> list[dict[str, Any]]:
    if isinstance(value, dict):
        value = value.get("hydra:member", value.get("member", []))
    return [item for item in value or [] if isinstance(item, dict)]


class MailTm:
    """mail.tm: private inbox behind a bearer token (8 requests/s per IP)."""

    name = "mailtm"
    label = "mail.tm"
    private = True
    base = "https://api.mail.tm"

    async def create(self, http: aiohttp.ClientSession) -> Mailbox:
        domains = [
            d["domain"]
            for d in _members(await _request(http, "GET", f"{self.base}/domains"))
            if d.get("isActive", True)
        ]
        if not domains:
            raise TempMailError("mail.tm offers no domains right now")
        address = f"{_random_local_part()}@{secrets.choice(domains)}"
        password = secrets.token_urlsafe(18)
        body = {"address": address, "password": password}
        await _request(http, "POST", f"{self.base}/accounts", json=body)
        token = (await _request(http, "POST", f"{self.base}/token", json=body)).get("token")
        if not token:
            raise TempMailError("mail.tm returned no token")
        return Mailbox(self.name, address, {"password": password, "token": token})

    async def messages(self, http: aiohttp.ClientSession, mailbox: Mailbox) -> list[MailMessage]:
        headers = {"Authorization": f"Bearer {mailbox.credentials['token']}"}
        listed = _members(await _request(http, "GET", f"{self.base}/messages", headers=headers))
        result: list[MailMessage] = []
        for item in listed:
            detail = await _request(http, "GET", f"{self.base}/messages/{item['id']}", headers=headers)
            html = detail.get("html") or ""
            if isinstance(html, list):
                html = "\n".join(str(part) for part in html)
            sender = detail.get("from") or {}
            result.append(
                MailMessage(
                    id=str(item["id"]),
                    sender=str(sender.get("address", "")) if isinstance(sender, dict) else str(sender),
                    subject=str(detail.get("subject") or ""),
                    text=str(detail.get("text") or ""),
                    html=str(html),
                )
            )
        return result


class DropMail:
    """dropmail.me: session-scoped inbox over GraphQL with a free af_ token."""

    name = "dropmail"
    label = "DropMail.me"
    private = True
    base = "https://dropmail.me/api/graphql"

    def __init__(self, token: str | None = None) -> None:
        self.token = token or os.environ.get("USR_DROPMAIL_TOKEN")

    async def _token(self, http: aiohttp.ClientSession) -> str:
        # DropMail stopped accepting made-up tokens in June 2026; its free
        # af_ tokens come from dropmail.me/api and are set in the environment.
        if not self.token:
            raise TempMailError(
                "DropMail needs a free af_ token from dropmail.me/api in USR_DROPMAIL_TOKEN"
            )
        return self.token

    async def _query(self, http: aiohttp.ClientSession, token: str, query: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
        payload = await _request(
            http, "POST", f"{self.base}/{token}", json={"query": query, "variables": variables or {}}
        )
        if payload.get("errors"):
            raise TempMailError(f"DropMail: {payload['errors'][0].get('message', payload['errors'])}")
        return payload.get("data") or {}

    async def create(self, http: aiohttp.ClientSession) -> Mailbox:
        token = await self._token(http)
        data = await self._query(
            http, token, "mutation { introduceSession { id expiresAt addresses { address } } }"
        )
        session = data.get("introduceSession") or {}
        addresses = session.get("addresses") or []
        if not session.get("id") or not addresses:
            raise TempMailError("DropMail returned no session")
        return Mailbox(self.name, addresses[0]["address"], {"token": token, "session_id": session["id"]})

    async def messages(self, http: aiohttp.ClientSession, mailbox: Mailbox) -> list[MailMessage]:
        data = await self._query(
            http,
            mailbox.credentials["token"],
            "query ($id: ID!) { session(id: $id) { mails { id fromAddr headerSubject text html } } }",
            {"id": mailbox.credentials["session_id"]},
        )
        session = data.get("session")
        if session is None:
            raise TempMailError("DropMail session expired")
        return [
            MailMessage(
                id=str(mail["id"]),
                sender=str(mail.get("fromAddr") or ""),
                subject=str(mail.get("headerSubject") or ""),
                text=str(mail.get("text") or ""),
                html=str(mail.get("html") or ""),
            )
            for mail in session.get("mails") or []
        ]


class _PublicMailbox:
    """Shared shape of GrabMail and Catchmail: any address, no auth, public."""

    name: str
    label: str
    private = False
    list_url: str
    message_url: str
    domains: tuple[str, ...]

    async def create(self, http: aiohttp.ClientSession) -> Mailbox:
        return Mailbox(self.name, f"{_random_local_part(14)}@{secrets.choice(self.domains)}")

    def _body(self, detail: dict[str, Any]) -> tuple[str, str]:
        return str(detail.get("text") or ""), str(detail.get("html") or "")

    async def messages(self, http: aiohttp.ClientSession, mailbox: Mailbox) -> list[MailMessage]:
        listed = (await _request(http, "GET", self.list_url, params={"address": mailbox.address})).get("messages") or []
        result: list[MailMessage] = []
        for item in listed:
            detail = await _request(
                http, "GET", self.message_url.format(id=item["id"]), params={"mailbox": mailbox.address}
            )
            text, html = self._body(detail)
            result.append(
                MailMessage(
                    id=str(item["id"]),
                    sender=str(detail.get("from") or item.get("from") or ""),
                    subject=str(detail.get("subject") or item.get("subject") or ""),
                    text=text,
                    html=html,
                )
            )
        return result


class GrabMail(_PublicMailbox):
    """grabmail.io: public inbox, 60 requests/min and 1,000/day per IP."""

    name = "grabmail"
    label = "GrabMail"
    list_url = "https://grabmail.io/api/v1/mailbox"
    message_url = "https://grabmail.io/api/v1/message/{id}"
    domains = ("grabmail.io", "mixozia.com", "linqmail.com")


class Catchmail(_PublicMailbox):
    """catchmail.io: public inbox, 1 request/s per IP without a key."""

    name = "catchmail"
    label = "Catchmail"
    list_url = "https://api.catchmail.io/api/v1/mailbox"
    message_url = "https://api.catchmail.io/api/v1/message/{id}"
    domains = ("catchmail.io",)

    def _body(self, detail: dict[str, Any]) -> tuple[str, str]:
        body = detail.get("body") or {}
        return str(body.get("text") or ""), str(body.get("html") or "")


PROVIDERS: dict[str, Callable[[], TempMailProvider]] = {
    MailTm.name: MailTm,
    DropMail.name: DropMail,
    GrabMail.name: GrabMail,
    Catchmail.name: Catchmail,
}


def get_provider(name: str | None) -> TempMailProvider:
    factory = PROVIDERS.get((name or DEFAULT_PROVIDER).lower())
    if factory is None:
        raise ValueError(f"Unknown temporary mail service {name!r}")
    return factory()


def describe_providers() -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for name, factory in PROVIDERS.items():
        provider = factory()
        available = name != DropMail.name or bool(getattr(provider, "token", None))
        result.append(
            {"name": name, "label": provider.label, "private": provider.private, "available": available}
        )
    return result


async def wait_for_message(
    provider: TempMailProvider,
    http: aiohttp.ClientSession,
    mailbox: Mailbox,
    match: Callable[[MailMessage], bool],
    *,
    timeout: float = 300.0,
    interval: float = 6.0,
) -> MailMessage:
    """Poll the inbox until a message satisfies ``match``."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            for message in await provider.messages(http, mailbox):
                if match(message):
                    return message
        except TempMailError as exc:
            if "rate limited" not in str(exc):
                raise
        if time.monotonic() >= deadline:
            raise TempMailError(f"No verification mail reached {mailbox.address} within {int(timeout)}s")
        await asyncio.sleep(interval)


def find_link(message: MailMessage, pattern: re.Pattern[str]) -> str | None:
    for body in (message.text, message.html):
        found = pattern.search(body.replace("&amp;", "&"))
        if found:
            return found.group(0)
    return None
