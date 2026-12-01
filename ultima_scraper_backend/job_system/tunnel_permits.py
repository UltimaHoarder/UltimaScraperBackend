"""Download connections through each proxy tunnel, shared fairly by every task.

OnlyFans signs a download link for the IP that scraped it, so an account's
files can only come through that account's proxy: the tunnel, not the worker,
is what limits its downloads. Every part request through a tunnel holds one of
its permits, whichever task, worker or backend sends it, so the tunnel carries
at most ``downloads.tunnel_connections`` at once (DEFAULT_TUNNEL_CONNECTIONS
unless the proxy or the network sets it).

The permits are shared fairly: a task may hold more than an even share of the
tunnel only while no other task is waiting for it. When another task asks, the
one over its share gets no new permit until it is back under, so the newcomer
takes over connections as parts finish, without anything being cut off.

Permits are leases in a sorted set per tunnel, renewed while a part streams, so
a worker that dies cannot keep them. Without Redis, or if it fails, downloads go
ahead without permits (logged) rather than stopping.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import random
import time
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

logger = logging.getLogger(__name__)

KEY_PREFIX = "usr:tunnel_permits:"
DEFAULT_TUNNEL_CONNECTIONS = 64
# A streaming part renews its lease well before this runs out.
LEASE_SECONDS = 120.0
RENEW_SECONDS = 30.0
# A waiting task re-registers on every attempt; one that gave up drops out.
WAITER_SECONDS = 2.0
WAIT_INITIAL_SECONDS = 0.01
WAIT_MAX_SECONDS = 0.2
_FAIL_OPEN_LOG_SECONDS = 60.0

# KEYS[1]: the tunnel's permits (member "<share>|<token>", score = lease end);
# KEYS[2]: tasks waiting on it (member share, score = when the wait lapses).
# ARGV: limit, lease_ms, share, token, waiter_ms. Returns 1 when granted.
_ACQUIRE = """
local now_parts = redis.call('TIME')
local now = tonumber(now_parts[1]) * 1000 + math.floor(tonumber(now_parts[2]) / 1000)
local limit = tonumber(ARGV[1])
local share = ARGV[3]
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now)
local holders = redis.call('ZRANGE', KEYS[1], 0, -1)
local mine = 0
local tasks = {}
for _, member in ipairs(holders) do
  local owner = string.match(member, '^(.*)|')
  tasks[owner] = true
  if owner == share then mine = mine + 1 end
end
local others_waiting = false
for _, waiter in ipairs(redis.call('ZRANGE', KEYS[2], 0, -1)) do
  tasks[waiter] = true
  if waiter ~= share then others_waiting = true end
end
tasks[share] = true
local count = 0
for _ in pairs(tasks) do count = count + 1 end
local fair = math.ceil(limit / count)
if #holders < limit and (mine < fair or not others_waiting) then
  redis.call('ZADD', KEYS[1], now + tonumber(ARGV[2]), share .. '|' .. ARGV[4])
  redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]) * 2)
  redis.call('ZREM', KEYS[2], share)
  return 1
end
redis.call('ZADD', KEYS[2], now + tonumber(ARGV[5]), share)
redis.call('PEXPIRE', KEYS[2], tonumber(ARGV[5]) * 2)
return 0
"""

# Extends a held lease (only if it is still held). ARGV: lease_ms, member.
_RENEW = """
local now_parts = redis.call('TIME')
local now = tonumber(now_parts[1]) * 1000 + math.floor(tonumber(now_parts[2]) / 1000)
if redis.call('ZSCORE', KEYS[1], ARGV[2]) then
  redis.call('ZADD', KEYS[1], now + tonumber(ARGV[1]), ARGV[2])
  redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[1]) * 2)
end
return 1
"""


def tunnel_key(proxy_url: str) -> str:
    # Proxy URLs carry credentials; Redis key names must not.
    return KEY_PREFIX + hashlib.sha256(proxy_url.encode()).hexdigest()[:24]


class Permit:
    """One held connection; ``renew`` it while the part keeps streaming."""

    def __init__(self, permits: TunnelPermits | None, key: str, member: str) -> None:
        self._permits = permits
        self._key = key
        self._member = member
        self._renewed = time.monotonic()

    async def renew(self) -> None:
        if self._permits is None or time.monotonic() - self._renewed < RENEW_SECONDS:
            return
        self._renewed = time.monotonic()
        await self._permits.renew(self._key, self._member)


_UNBOUNDED = Permit(None, "", "")


class TunnelPermits:
    """Shared, fair connection permits per proxy tunnel."""

    def __init__(self, client: Any, *, lease_seconds: float = LEASE_SECONDS) -> None:
        self.client = client
        self.lease_ms = int(lease_seconds * 1000)
        self.waiter_ms = int(WAITER_SECONDS * 1000)
        self._acquire = client.register_script(_ACQUIRE)
        self._renew = client.register_script(_RENEW)
        self._fail_open_logged = float("-inf")

    @asynccontextmanager
    async def permit(self, proxy_url: str, limit: int, share: str) -> AsyncGenerator[Permit]:
        key = tunnel_key(proxy_url)
        member = await self.acquire(key, max(1, int(limit)), share)
        try:
            yield Permit(self, key, member) if member is not None else _UNBOUNDED
        finally:
            if member is not None:
                await self.release(key, member)

    async def acquire(self, key: str, limit: int, share: str) -> str | None:
        """Wait for a permit; None means Redis failed and the request goes unbounded."""
        token = uuid.uuid4().hex
        # The share (a task id) never contains "|", so the member splits cleanly.
        share = share.replace("|", "_")
        delay = WAIT_INITIAL_SECONDS
        while True:
            try:
                if await self._acquire(
                    keys=[key, f"{key}:waiting"], args=[limit, self.lease_ms, share, token, self.waiter_ms]
                ):
                    return f"{share}|{token}"
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - fail open, never stall downloads
                now = time.monotonic()
                if now - self._fail_open_logged >= _FAIL_OPEN_LOG_SECONDS:
                    self._fail_open_logged = now
                    logger.warning("Tunnel permits unavailable (%s); downloading without them", type(exc).__name__)
                return None
            await asyncio.sleep(delay * (0.5 + random.random()))
            delay = min(delay * 2, WAIT_MAX_SECONDS)

    async def renew(self, key: str, member: str) -> None:
        try:
            await self._renew(keys=[key], args=[self.lease_ms, member])
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug("Could not renew a tunnel permit", exc_info=True)

    async def release(self, key: str, member: str) -> None:
        try:
            await self.client.zrem(key, member)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug("Could not release a tunnel permit", exc_info=True)


_permits: TunnelPermits | None = None


def configure(client: Any) -> TunnelPermits | None:
    """Share this process's proxied downloads through Redis (None: unshared)."""
    global _permits
    _permits = TunnelPermits(client) if client is not None else None
    return _permits


@asynccontextmanager
async def tunnel_permit(proxy_url: str | None, limit: int | None, share: str) -> AsyncGenerator[Permit]:
    """A connection through ``proxy_url``'s tunnel; direct downloads have no tunnel."""
    if proxy_url is None or limit is None or _permits is None:
        yield _UNBOUNDED
        return
    async with _permits.permit(proxy_url, limit, share) as permit:
        yield permit
