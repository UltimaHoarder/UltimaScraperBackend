"""Mega's JSON API, just enough to give a folder a public link.

megatools uploads, but can only link single files. A folder link needs the
folder shared with "EXP" under a share key, and every node inside it given a
copy of its key encrypted with that share key, so whoever opens the link can
decrypt the files. Those copies are sent in the share request (``cr``) for
the whole subtree, so the link is made after the part's files are uploaded.
A folder already shared keeps its share key; a later call adds the keys of
nodes uploaded since.

Login covers both account versions: v2 (PBKDF2-SHA512, ``us0`` reports the
salt) and v1 (Mega's AES key schedule).
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import random
import secrets
import struct
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

import aiohttp
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

from .base import ProviderError

API_URL = "https://g.api.mega.co.nz/cs"
LINK_BASE = "https://mega.nz/folder"
FOLDER = 1
ROOT = 2
RETRIES = 6
# Mega error codes worth naming.
EAGAIN = -3
ERATELIMIT = -4
ENOENT = -9
EBLOCKED = -16
EEXPIRED = -8
_ERRORS = {
    -2: "invalid arguments",
    -3: "busy, try again",
    -4: "rate limited",
    -6: "too many requests",
    -9: "not found",
    -11: "access denied",
    -14: "decryption failed",
    -15: "invalid session",
    -16: "account blocked",
    -17: "over quota",
    -26: "two-factor code required",
}


class MegaApiError(ProviderError):
    def __init__(self, code: int, context: str) -> None:
        self.code = code
        super().__init__(f"Mega {context}: {_ERRORS.get(code, 'error')} ({code})")


# ------------------------------------------------------------------ encoding


def b64encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode().rstrip("=")


def b64decode(text: str) -> bytes:
    text = text.replace(",", "")
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def to_a32(data: bytes) -> list[int]:
    data = data + b"\0" * (-len(data) % 4)
    return list(struct.unpack(f">{len(data) // 4}I", data))


def from_a32(values: Iterable[int]) -> bytes:
    values = list(values)
    return struct.pack(f">{len(values)}I", *values)


def aes_ecb_encrypt(key: bytes, data: bytes) -> bytes:
    encryptor = Cipher(algorithms.AES(key), modes.ECB()).encryptor()
    return encryptor.update(data) + encryptor.finalize()


def aes_ecb_decrypt(key: bytes, data: bytes) -> bytes:
    decryptor = Cipher(algorithms.AES(key), modes.ECB()).decryptor()
    return decryptor.update(data) + decryptor.finalize()


def aes_cbc_decrypt(key: bytes, data: bytes) -> bytes:
    decryptor = Cipher(algorithms.AES(key), modes.CBC(b"\0" * 16)).decryptor()
    return decryptor.update(data) + decryptor.finalize()


def aes_cbc_encrypt(key: bytes, data: bytes) -> bytes:
    encryptor = Cipher(algorithms.AES(key), modes.CBC(b"\0" * 16)).encryptor()
    return encryptor.update(data) + encryptor.finalize()


# --------------------------------------------------------------- key setup


def prepare_key_v1(password: str) -> bytes:
    """Mega's original password key: 65536 rounds of AES over the password."""
    words = to_a32(password.encode())
    keys = [from_a32((words[j : j + 4] + [0, 0, 0])[:4]) for j in range(0, len(words), 4)]
    ciphers = [Cipher(algorithms.AES(k), modes.ECB()).encryptor() for k in keys]
    pkey = from_a32([0x93C467E3, 0x7DB0C7A4, 0xD1BE3F81, 0x0152CB56])
    for _ in range(0x10000):
        for cipher in ciphers:
            pkey = cipher.update(pkey)
    return pkey


def user_hash_v1(email: str, password_key: bytes) -> str:
    words = to_a32(email.encode())
    h32 = [0, 0, 0, 0]
    for index, word in enumerate(words):
        h32[index % 4] ^= word
    data = from_a32(h32)
    cipher = Cipher(algorithms.AES(password_key), modes.ECB()).encryptor()
    for _ in range(0x4000):
        data = cipher.update(data)
    hashed = to_a32(data)
    return b64encode(from_a32([hashed[0], hashed[2]]))


def derive_v2(password: str, salt: bytes) -> tuple[bytes, str]:
    derived = hashlib.pbkdf2_hmac("sha512", password.encode(), salt, 100_000, 32)
    return derived[:16], b64encode(derived[16:])


def _mpi(data: bytes, offset: int) -> tuple[int, int]:
    bits = (data[offset] << 8) | data[offset + 1]
    length = (bits + 7) // 8
    start = offset + 2
    return int.from_bytes(data[start : start + length], "big"), start + length


def decrypt_session_id(csid: str, private_key: bytes) -> str:
    """The session id from ``csid``, with the RSA key from ``privk``."""
    p, offset = _mpi(private_key, 0)
    q, offset = _mpi(private_key, offset)
    d, _ = _mpi(private_key, offset)
    cipher, _ = _mpi(b64decode(csid), 0)
    plain = pow(cipher, d, p * q)
    raw = plain.to_bytes((plain.bit_length() + 7) // 8, "big")
    return b64encode(raw[:43])


def decrypt_key(encrypted: bytes, key: bytes) -> bytes:
    return b"".join(aes_ecb_decrypt(key, encrypted[i : i + 16]) for i in range(0, len(encrypted), 16))


def encrypt_key(plain: bytes, key: bytes) -> bytes:
    return b"".join(aes_ecb_encrypt(key, plain[i : i + 16]) for i in range(0, len(plain), 16))


def attribute_key(node_key: bytes) -> bytes:
    """Files carry 32-byte keys whose halves XOR to the attribute key."""
    if len(node_key) == 32:
        words = to_a32(node_key)
        return from_a32([words[i] ^ words[i + 4] for i in range(4)])
    return node_key[:16]


def decrypt_attributes(encoded: str, node_key: bytes) -> dict[str, Any]:
    raw = aes_cbc_decrypt(attribute_key(node_key), b64decode(encoded)).rstrip(b"\0")
    if not raw.startswith(b"MEGA"):
        return {}
    try:
        return json.loads(raw[4:].decode(errors="replace"))
    except ValueError:
        return {}


def encrypt_attributes(attributes: dict[str, Any], node_key: bytes) -> str:
    raw = b"MEGA" + json.dumps(attributes, separators=(",", ":")).encode()
    raw += b"\0" * (-len(raw) % 16)
    return b64encode(aes_cbc_encrypt(attribute_key(node_key), raw))


# ------------------------------------------------------------------- client


@dataclass(slots=True)
class Node:
    handle: str
    parent: str
    kind: int
    key: bytes | None
    name: str | None


@dataclass(slots=True)
class Session:
    sid: str
    user_handle: str
    master_key: bytes
    share_keys: dict[str, bytes] = field(default_factory=dict)


class MegaApi:
    def __init__(self, http: aiohttp.ClientSession, *, url: str = API_URL) -> None:
        self.http = http
        self.url = url
        self.seq = random.randint(0, 0xFFFFFFFF)
        self.sid: str | None = None

    async def call(self, *commands: dict[str, Any], context: str = "request") -> list[Any]:
        for attempt in range(RETRIES):
            self.seq += 1
            params: dict[str, str] = {"id": str(self.seq)}
            if self.sid:
                params["sid"] = self.sid
            async with self.http.post(self.url, params=params, json=list(commands)) as response:
                if response.status in {500, 502, 503, 504}:
                    await asyncio.sleep(2 * (attempt + 1))
                    continue
                payload = await response.json(content_type=None)
            if isinstance(payload, int):
                if payload in {EAGAIN, ERATELIMIT} and attempt + 1 < RETRIES:
                    await asyncio.sleep(2 * (attempt + 1))
                    continue
                raise MegaApiError(payload, context)
            results = list(payload)
            for result in results:
                if isinstance(result, int) and result < 0:
                    if result in {EAGAIN, ERATELIMIT} and attempt + 1 < RETRIES:
                        break
                    raise MegaApiError(result, context)
            else:
                return results
            await asyncio.sleep(2 * (attempt + 1))
        raise MegaApiError(EAGAIN, context)

    async def login(self, email: str, password: str) -> Session:
        email = email.strip().lower()
        [pre] = await self.call({"a": "us0", "user": email}, context="login")
        if isinstance(pre, dict) and int(pre.get("v", 1)) == 2 and pre.get("s"):
            password_key, user_hash = derive_v2(password, b64decode(pre["s"]))
        else:
            password_key = await asyncio.to_thread(prepare_key_v1, password)
            user_hash = await asyncio.to_thread(user_hash_v1, email, password_key)
        [result] = await self.call({"a": "us", "user": email, "uh": user_hash}, context="login")
        if not isinstance(result, dict) or "k" not in result:
            raise ProviderError(f"Mega login returned no key: {result!r}"[:300])
        master_key = decrypt_key(b64decode(result["k"]), password_key)
        if "csid" in result:
            private_key = decrypt_key(b64decode(result["privk"]), master_key)
            sid = decrypt_session_id(result["csid"], private_key)
        elif "tsid" in result:
            sid = result["tsid"]
        else:
            raise ProviderError("Mega login returned no session")
        self.sid = sid
        user_handle = result.get("u")
        if not user_handle:
            [user] = await self.call({"a": "ug"}, context="account")
            user_handle = user.get("u", "")
        return Session(sid=sid, user_handle=str(user_handle), master_key=master_key)

    async def quota(self) -> tuple[int | None, int]:
        """Return ``(total_bytes, used_bytes)`` for the logged-in account."""
        [result] = await self.call({"a": "uq", "strg": 1, "xfer": 1, "pro": 1}, context="quota")
        if not isinstance(result, dict):
            raise ProviderError(f"Mega quota returned unexpected payload: {result!r}"[:300])
        total = int(result.get("mstrg") or 0) or None
        used = int(result.get("cstrg") or 0)
        return total, used

    def _node_key(self, session: Session, encoded: str) -> bytes | None:
        """The node key from ``owner:key/owner:key``, by our user or a share we own."""
        for part in encoded.split("/"):
            owner, _, value = part.partition(":")
            if not value:
                continue
            if owner == session.user_handle:
                key = session.master_key
            elif owner in session.share_keys:
                key = session.share_keys[owner]
            else:
                continue
            try:
                return decrypt_key(b64decode(value), key)
            except ValueError:
                continue
        return None

    async def nodes(self, session: Session) -> dict[str, Node]:
        [listing] = await self.call({"a": "f", "c": 1, "r": 1}, context="listing")
        for share in listing.get("ok") or []:
            try:
                session.share_keys[share["h"]] = decrypt_key(b64decode(share["k"]), session.master_key)
            except (KeyError, ValueError):
                continue
        found: dict[str, Node] = {}
        for item in listing.get("f") or []:
            kind = int(item.get("t", 0))
            key = self._node_key(session, str(item.get("k", ""))) if item.get("k") else None
            name = None
            if kind == ROOT:
                name = ""
            elif key is not None and item.get("a"):
                name = decrypt_attributes(item["a"], key).get("n")
            found[item["h"]] = Node(item["h"], str(item.get("p", "")), kind, key, name)
        return found

    @staticmethod
    def find_folder(nodes: dict[str, Node], path: str) -> Node | None:
        current = next((n for n in nodes.values() if n.kind == ROOT), None)
        for segment in [s for s in path.split("/") if s]:
            if current is None:
                return None
            current = next(
                (n for n in nodes.values() if n.parent == current.handle and n.kind == FOLDER and n.name == segment),
                None,
            )
        return current

    @staticmethod
    def subtree(nodes: dict[str, Node], root: str) -> list[Node]:
        children: dict[str, list[Node]] = {}
        for node in nodes.values():
            children.setdefault(node.parent, []).append(node)
        result: list[Node] = []
        pending = [root]
        while pending:
            for child in children.get(pending.pop(), []):
                result.append(child)
                if child.kind == FOLDER:
                    pending.append(child.handle)
        return result

    async def export_folder(self, session: Session, path: str) -> str:
        """A public link to the folder at ``path`` (relative to the cloud root)."""
        nodes = await self.nodes(session)
        folder = self.find_folder(nodes, path)
        if folder is None or folder.key is None:
            raise MegaApiError(ENOENT, f"folder {path}")
        share_key = session.share_keys.get(folder.handle) or secrets.token_bytes(16)
        inner = [n for n in self.subtree(nodes, folder.handle) if n.key is not None]
        targets = [folder, *inner]
        await self.call(
            {
                "a": "s2",
                "n": folder.handle,
                "s": [{"u": "EXP", "r": 0}],
                "ok": b64encode(encrypt_key(share_key, session.master_key)),
                "ha": b64encode(aes_ecb_encrypt(session.master_key, (folder.handle * 2).encode())),
                "cr": [
                    [folder.handle],
                    [node.handle for node in targets],
                    [
                        value
                        for index, node in enumerate(targets)
                        for value in (0, index, b64encode(encrypt_key(node.key or b"", share_key)))
                    ],
                ],
            },
            context=f"sharing {path}",
        )
        [public_handle] = await self.call({"a": "l", "n": folder.handle}, context=f"linking {path}")
        return f"{LINK_BASE}/{public_handle}#{b64encode(share_key)}"

    @staticmethod
    def find_path(nodes: dict[str, Node], path: str) -> Node | None:
        """The node at ``path`` (folders on the way, the last part file or folder)."""
        segments = [s for s in path.split("/") if s]
        current = next((n for n in nodes.values() if n.kind == ROOT), None)
        for position, segment in enumerate(segments):
            if current is None:
                return None
            last = position == len(segments) - 1
            current = next(
                (
                    n
                    for n in nodes.values()
                    if n.parent == current.handle and n.name == segment and (last or n.kind == FOLDER)
                ),
                None,
            )
        return current

    async def _delete(self, handles: list[str]) -> None:
        for offset in range(0, len(handles), 100):
            batch = handles[offset : offset + 100]
            try:
                await self.call(*({"a": "d", "n": h} for h in batch), context="deleting")
            except MegaApiError as exc:
                if exc.code != ENOENT:
                    raise
                # Something in the batch was already gone: go one by one.
                for handle in batch:
                    try:
                        await self.call({"a": "d", "n": handle}, context="deleting")
                    except MegaApiError as inner:
                        if inner.code != ENOENT:
                            raise

    async def delete_paths(self, session: Session, paths: Iterable[str]) -> tuple[int, int]:
        """Delete these files, then every folder on their way left empty.

        Folders that still hold anything stay. Paths already gone are
        skipped. Returns (files deleted, folders deleted)."""
        nodes = await self.nodes(session)
        targets = [node for path in paths if (node := self.find_path(nodes, path)) is not None]
        deleted = {node.handle for node in targets}
        await self._delete([node.handle for node in targets])

        children: dict[str, list[Node]] = {}
        for node in nodes.values():
            children.setdefault(node.parent, []).append(node)
        candidates: set[str] = set()
        for node in targets:
            parent = nodes.get(node.parent)
            while parent is not None and parent.kind == FOLDER:
                candidates.add(parent.handle)
                parent = nodes.get(parent.parent)

        def depth(handle: str) -> int:
            level, node = 0, nodes.get(handle)
            while node is not None and node.kind == FOLDER:
                level += 1
                node = nodes.get(node.parent)
            return level

        emptied: list[str] = []
        # Deepest first, so a parent sees its emptied children as gone.
        for handle in sorted(candidates, key=depth, reverse=True):
            remaining = [c for c in children.get(handle, []) if c.handle not in deleted]
            if not remaining:
                emptied.append(handle)
                deleted.add(handle)
        await self._delete(emptied)
        return len(targets), len(emptied)
