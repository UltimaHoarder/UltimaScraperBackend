"""Mega through megacmd (``mega-exec``) or megatools.

With ``megacmd``, each account/part runs its own isolated ``mega-cmd-server``
by setting a private ``HOME``, ``XDG_RUNTIME_DIR``, and ``MEGACMD_SOCKET_NAME``,
allowing multiple Mega accounts to run concurrently without colliding on a
single global login, and shutting down cleanly with ``mega-quit`` when done.

With ``megatools`` (1.11 ``megatools`` or legacy ``megareg``/``megadf``/
``megamkdir``/``megaput``), every call gets its own 0600 config file.
``USR_MEGACMD_BIN`` or ``USR_MEGATOOLS_BIN`` selects a specific binary.

Folder share links and deletes use Mega's JSON API directly
(``mega_api.MegaApi``).
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import re
import secrets
import shutil
import signal
import tempfile
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import aiohttp

from .. import tempmail
from ..tempmail import Mailbox
from .base import (
    AccountCredentials,
    AccountFull,
    CaptchaRequired,
    CreatedAccount,
    PartSession,
    ProgressCallback,
    ProviderError,
    Quota,
    RemoteFile,
    split_remote,
)
from .mega_api import MegaApi

FREE_QUOTA = 20 * 1024**3
COMMAND_TIMEOUT = 120.0
# Long enough for a multi-GB file on a slow link; the task heartbeat keeps
# the claim alive meanwhile.
UPLOAD_TIMEOUT = 12 * 3600.0
QUIT_TIMEOUT = 5.0
SERVER_START_TIMEOUT = 30.0
# Once a command has exited, how long to wait for output still in its pipes.
DRAIN_SECONDS = 2.0
VERIFY_LINK = re.compile(r"https://mega\.(?:nz|io|co\.nz)/#?confirm[^\s\"'<>)]+")
_LEGACY = {"reg": "megareg", "df": "megadf", "mkdir": "megamkdir", "put": "megaput"}
_SIZE = re.compile(r"([\d.]+)\s*([KMGT]i?B|B)?", re.IGNORECASE)
_UNITS = {
    "b": 1,
    "kib": 1024,
    "kb": 1024,
    "mib": 1024**2,
    "mb": 1024**2,
    "gib": 1024**3,
    "gb": 1024**3,
    "tib": 1024**4,
    "tb": 1024**4,
}
# Matches both megatools (": 45.00% - ") and megacmd (": 45.00 %)").
_PUT_PROGRESS = re.compile(r":\s*([\d.]+)\s*%(?:\s*-|\s*\))")


def _resolve_megacmd() -> str | None:
    explicit = os.environ.get("USR_MEGACMD_BIN")
    if explicit:
        return explicit
    return shutil.which("mega-exec")


def _resolve_megacmd_server() -> str | None:
    explicit = os.environ.get("USR_MEGACMD_SERVER_BIN")
    if explicit:
        return explicit
    client = _resolve_megacmd()
    beside = Path(client).with_name("mega-cmd-server") if client else None
    if beside is not None and beside.is_file():
        return str(beside)
    if os.environ.get("USR_MEGACMD_BIN"):
        # A chosen client gets its own server or none: never a mismatched one.
        return None
    return shutil.which("mega-cmd-server")


def _resolve_command(sub: str) -> list[str] | None:
    explicit = os.environ.get("USR_MEGATOOLS_BIN")
    if explicit:
        return [explicit, sub]
    if shutil.which("megatools"):
        return ["megatools", sub]
    legacy = shutil.which(_LEGACY[sub])
    return [legacy] if legacy else None


def _resolve_cli() -> Literal["megacmd", "megatools"] | None:
    if os.environ.get("USR_MEGACMD_BIN"):
        return "megacmd"
    if os.environ.get("USR_MEGATOOLS_BIN"):
        return "megatools"
    if _resolve_megacmd() is not None:
        return "megacmd"
    if _resolve_command("put") is not None:
        return "megatools"
    return None


def _ini_value(value: str | None) -> str:
    """Escape for megatools' GKeyFile config: backslashes and line breaks."""
    if value is None or "\n" in value or "\r" in value:
        raise ProviderError("Mega login has an empty or multi-line value")
    escaped = value.replace("\\", "\\\\")
    # GKeyFile strips leading spaces unless escaped.
    return "\\s" + escaped[1:] if escaped.startswith(" ") else escaped


def parse_put_progress(line: str, size: int) -> int | None:
    """Bytes sent so far, from a megatools or megacmd put progress line."""
    found = _PUT_PROGRESS.search(line)
    if not found:
        return None
    return min(int(size * float(found.group(1)) / 100), size)


async def _read_stream(
    stream: asyncio.StreamReader, on_line: Callable[[str], None]
) -> bytes:
    chunks: list[bytes] = []
    buffer = b""
    while chunk := await stream.read(4096):
        chunks.append(chunk)
        buffer += chunk
        *lines, buffer = re.split(rb"[\r\n]", buffer)
        for raw in lines:
            if raw.strip():
                on_line(raw.decode(errors="replace"))
    if buffer.strip():
        on_line(buffer.decode(errors="replace"))
    return b"".join(chunks)


async def _stream(
    process: asyncio.subprocess.Process, on_line: Callable[[str], None]
) -> tuple[bytes, bytes]:
    """Feed stdout/stderr lines to ``on_line`` as they arrive; collect both."""
    assert process.stdout is not None and process.stderr is not None
    out, err = await asyncio.gather(
        _read_stream(process.stdout, on_line),
        _read_stream(process.stderr, on_line),
    )
    await process.wait()
    return out, err


async def _collect(
    process: asyncio.subprocess.Process, on_line: Callable[[str], None] | None
) -> tuple[bytes, bytes]:
    """Both outputs, ``on_line`` fed stdout lines as they come.

    Ends shortly after the process exits even when a child it spawned (a
    background server) still holds the pipes open."""
    assert process.stdout is not None and process.stderr is not None
    out: list[bytes] = []
    err: list[bytes] = []

    async def pump(stream: asyncio.StreamReader, sink: list[bytes], lines: bool) -> None:
        buffer = b""
        while chunk := await stream.read(4096):
            sink.append(chunk)
            if lines and on_line is not None:
                buffer += chunk
                *complete, buffer = re.split(rb"[\r\n]", buffer)
                for raw in complete:
                    if raw.strip():
                        on_line(raw.decode(errors="replace"))

    readers = [
        asyncio.ensure_future(pump(process.stdout, out, True)),
        asyncio.ensure_future(pump(process.stderr, err, False)),
    ]
    try:
        # Not process.wait(): asyncio's wait also waits for every pipe to
        # close, which a background child holding them never lets happen.
        while process.returncode is None:
            done, _ = await asyncio.wait(readers, timeout=0.1)
            if len(done) == len(readers):
                break  # Pipes closed; returncode follows right away.
        _, pending = await asyncio.wait(readers, timeout=DRAIN_SECONDS)
        for reader in pending:
            reader.cancel()
    finally:
        for reader in readers:
            if not reader.done():
                reader.cancel()
        if process.returncode is not None:
            # Release our ends of pipes a background child may still hold.
            transport = getattr(process, "_transport", None)
            if transport is not None:
                transport.close()
    while process.returncode is None:
        await asyncio.sleep(0.05)
    return b"".join(out), b"".join(err)


def parse_size(output: str) -> int:
    """Bytes from ``megatools df`` output: a plain number, or ``12.5 GiB``."""
    text = output.strip().splitlines()[-1] if output.strip() else ""
    if ":" in text:
        text = text.split(":", 1)[1]
    found = _SIZE.search(text)
    if not found:
        raise ProviderError(f"Could not read a size from megatools: {output.strip()[:200]!r}")
    value, unit = found.groups()
    return int(float(value) * _UNITS[(unit or "b").lower()])


_EXPORT_LINK = re.compile(r"https://mega\.nz/folder/[A-Za-z0-9_-]+#[A-Za-z0-9_-]+")


def parse_export_link(output: str) -> str | None:
    """The folder link in ``mega-export`` output, if it printed one."""
    match = _EXPORT_LINK.search(output)
    return match.group(0) if match else None


def parse_megacmd_df(output: str) -> tuple[int | None, int]:
    """Return ``(total_bytes, used_bytes)`` from ``mega-exec df`` output."""
    match = re.search(r"USED STORAGE:\s*(\d+).*?\bof\s+(\d+)", output, re.IGNORECASE)
    if not match:
        raise ProviderError(f"Could not read storage quota from megacmd: {output.strip()[:200]!r}")
    used = int(match.group(1))
    total = int(match.group(2)) or None
    return total, used


def parse_verify_state(output: str) -> str:
    """The state token in ``megatools reg --verify <state> @LINK@``."""
    found = re.search(r"--verify\s+(\S+)", output)
    if not found:
        raise ProviderError(f"megatools did not return a verification state: {output.strip()[:300]!r}")
    return found.group(1)


@dataclass(slots=True)
class _MegaCmdEnv:
    """Isolated HOME + socket so multiple megacmd daemons never collide."""

    home: Path
    socket_name: str
    logged_in: bool = False
    # The server this env started, so it can always be stopped.
    server: asyncio.subprocess.Process | None = None

    @property
    def socket(self) -> Path:
        return self.home / ".megaCmd" / self.socket_name

    def env(self) -> dict[str, str]:
        return {
            **os.environ,
            "HOME": str(self.home),
            "XDG_RUNTIME_DIR": str(self.home),
            "MEGACMD_SOCKET_NAME": self.socket_name,
        }


def _new_megacmd_env() -> _MegaCmdEnv:
    home = Path(tempfile.mkdtemp(prefix="usr-mc-"))
    socket_name = f"mc_{os.getpid()}_{secrets.token_hex(4)}.sock"
    return _MegaCmdEnv(home=home, socket_name=socket_name)


def _megacmd_log_tail(ctx: _MegaCmdEnv, lines: int = 6) -> str:
    """The last warnings and errors of the server log, for an error message."""
    log = ctx.home / ".megaCmd" / "megacmdserver.log"
    try:
        content = log.read_text(errors="replace").splitlines()
    except OSError:
        return ""
    picked = [line for line in content if " ERR " in line or " WARN " in line][-lines:]
    return " / ".join(line.split(" ", 1)[-1][:200] for line in picked)


def _raise_cli_error(tool: str, sub: str, out: str, err: str) -> None:
    message = (err or out).strip()[:500]
    lowered = message.lower()
    if "captcha" in lowered:
        raise CaptchaRequired(f"Mega asked for a captcha: {message}")
    if "over quota" in lowered or ("storage" in lowered and "exceed" in lowered):
        raise AccountFull(message)
    raise ProviderError(f"{tool} {sub} failed: {message}")


_FIRST_NAMES = ("Alex", "Sam", "Jordan", "Taylor", "Casey", "Morgan", "Riley", "Jamie", "Robin", "Drew")
_LAST_NAMES = ("Walker", "Hayes", "Brooks", "Reed", "Carter", "Ellis", "Foster", "Grant", "Lane", "Parker")


def signup_name() -> str:
    """A "First Last" name: MEGAcmd's signup refuses a name without a surname."""
    return f"{secrets.choice(_FIRST_NAMES)} {secrets.choice(_LAST_NAMES)}"


class MegaProvider:
    name = "mega"
    label = "Mega"
    default_quota: int | None = FREE_QUOTA
    supports_auto_accounts = True
    requires_mailbox = True
    supports_folder_links = True

    def available(self) -> bool:
        return _resolve_cli() is not None

    # ------------------------------------------------------------ subprocesses

    async def _exec(
        self,
        argv: Sequence[str],
        *,
        env: dict[str, str] | None = None,
        timeout: float = COMMAND_TIMEOUT,
        on_line: Callable[[str], None] | None = None,
    ) -> tuple[int, str, str]:
        process = await asyncio.create_subprocess_exec(
            *argv,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
        )
        try:
            stdout, stderr = await asyncio.wait_for(_collect(process, on_line), timeout=timeout)
        except TimeoutError:
            with contextlib.suppress(ProcessLookupError):
                process.kill()
            await process.wait()
            # A bare TimeoutError says nothing on the account; name the command.
            tool = Path(argv[0]).name
            sub = argv[1] if len(argv) > 1 and not str(argv[1]).startswith("-") else ""
            raise ProviderError(f"{tool} {sub} did not finish within {int(timeout)}s".replace("  ", " ")) from None
        except asyncio.CancelledError:
            with contextlib.suppress(ProcessLookupError):
                process.kill()
            await process.wait()
            raise
        assert process.returncode is not None
        return process.returncode, stdout.decode(errors="replace"), stderr.decode(errors="replace")

    async def _run(
        self,
        sub: str,
        args: Sequence[str],
        *,
        credentials: AccountCredentials | None = None,
        timeout: float = COMMAND_TIMEOUT,
        on_line: Callable[[str], None] | None = None,
    ) -> str:
        command = _resolve_command(sub)
        if command is None:
            raise ProviderError("megatools is not installed on this backend")
        config_path: str | None = None
        argv = list(command)
        if credentials is not None:
            fd, config_path = tempfile.mkstemp(prefix="usr-mega-", suffix=".ini")
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(
                    "[Login]\n"
                    f"Username = {_ini_value(credentials.email)}\n"
                    f"Password = {_ini_value(credentials.password)}\n"
                )
            os.chmod(config_path, 0o600)
            argv += ["--config", config_path, "--no-ask-password"]
        argv += list(args)
        try:
            code, out, err = await self._exec(argv, timeout=timeout, on_line=on_line)
        finally:
            if config_path:
                Path(config_path).unlink(missing_ok=True)
        if code != 0:
            _raise_cli_error("megatools", sub, out, err)
        return out + err

    async def _run_megacmd(
        self,
        ctx: _MegaCmdEnv,
        sub: str,
        args: Sequence[str],
        *,
        timeout: float = COMMAND_TIMEOUT,
        on_line: Callable[[str], None] | None = None,
        check: bool = True,
    ) -> tuple[int, str, str]:
        binary = _resolve_megacmd()
        if binary is None:
            raise ProviderError("megacmd (mega-exec) is not installed on this backend")
        if sub != "quit":
            await self._start_server(ctx)
        code, out, err = await self._exec(
            [binary, sub, *args], env=ctx.env(), timeout=timeout, on_line=on_line
        )
        if check and code != 0:
            _raise_cli_error("megacmd", sub, out, err)
        return code, out, err

    async def _start_server(self, ctx: _MegaCmdEnv) -> None:
        """Start this env's mega-cmd-server ourselves, its output discarded.

        Left to mega-exec, the server is spawned onto mega-exec's own pipes
        and keeps them open after mega-exec exits, so reading its output
        never ends. Owning the server also lets us always stop it."""
        if ctx.server is not None and ctx.server.returncode is None:
            return
        binary = _resolve_megacmd_server()
        if binary is None:
            return  # mega-exec starts one; _collect copes with the pipes.
        (ctx.home / ".megaCmd").mkdir(parents=True, exist_ok=True)
        ctx.server = await asyncio.create_subprocess_exec(
            binary,
            "--do-not-log-to-stdout",
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
            env=ctx.env(),
            start_new_session=True,
        )
        deadline = asyncio.get_running_loop().time() + SERVER_START_TIMEOUT
        while not ctx.socket.exists():
            if ctx.server.returncode is not None:
                raise ProviderError(f"mega-cmd-server exited ({ctx.server.returncode}) before it was ready")
            if asyncio.get_running_loop().time() >= deadline:
                raise ProviderError(f"mega-cmd-server was not ready within {int(SERVER_START_TIMEOUT)}s")
            await asyncio.sleep(0.1)

    async def _close_megacmd(self, ctx: _MegaCmdEnv) -> None:
        if _resolve_megacmd() is not None and ctx.home.exists():
            with contextlib.suppress(Exception):
                await self._run_megacmd(ctx, "quit", [], timeout=QUIT_TIMEOUT, check=False)
        server = ctx.server
        if server is not None and server.returncode is None:
            try:
                await asyncio.wait_for(server.wait(), timeout=QUIT_TIMEOUT)
            except TimeoutError:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(server.pid, signal.SIGKILL)
                await server.wait()
        shutil.rmtree(ctx.home, ignore_errors=True)

    async def _session_megacmd(self, session: PartSession) -> _MegaCmdEnv:
        ctx = session.local.get("megacmd")
        if ctx is None:
            ctx = _new_megacmd_env()
            session.local["megacmd"] = ctx
        if not ctx.logged_in:
            creds = session.credentials
            if not (creds.email and creds.password):
                raise ProviderError("Mega login requires email and password")
            await self._run_megacmd(ctx, "login", [creds.email, creds.password])
            ctx.logged_in = True
        return ctx

    async def close_session(self, session: PartSession) -> None:
        ctx = session.local.pop("megacmd", None)
        if ctx is not None:
            await self._close_megacmd(ctx)

    # --------------------------------------------------------------- provider

    async def create_account(
        self, http: aiohttp.ClientSession, mailbox: Mailbox | None
    ) -> CreatedAccount:
        if mailbox is None:
            raise ProviderError("Mega accounts need a mailbox to verify")
        cli = _resolve_cli()
        if cli is None:
            raise ProviderError("Neither megacmd nor megatools is installed on this backend")
        password = secrets.token_urlsafe(18).lstrip("-") or ("a" + secrets.token_urlsafe(17))
        name = signup_name()
        if cli == "megacmd":
            ctx = _new_megacmd_env()
            try:
                await self._run_megacmd(ctx, "signup", [mailbox.address, password, f"--name={name}"])
                provider = tempmail.get_provider(mailbox.provider)
                message = await tempmail.wait_for_message(
                    provider,
                    http,
                    mailbox,
                    lambda m: tempmail.find_link(m, VERIFY_LINK) is not None,
                )
                link = tempmail.find_link(message, VERIFY_LINK)
                assert link is not None
                await self._run_megacmd(ctx, "confirm", [link, mailbox.address, password])
            except ProviderError as exc:
                # The server's own log says what Mega was doing; keep its end.
                tail = _megacmd_log_tail(ctx)
                raise ProviderError(f"{exc}{f' | megacmd log: {tail}' if tail else ''}") from exc
            finally:
                await self._close_megacmd(ctx)
        else:
            output = await self._run(
                "reg",
                ["--scripted", "--register", "--email", mailbox.address, "--name", name, "--password", password],
            )
            state = parse_verify_state(output)
            provider = tempmail.get_provider(mailbox.provider)
            message = await tempmail.wait_for_message(
                provider,
                http,
                mailbox,
                lambda m: tempmail.find_link(m, VERIFY_LINK) is not None,
            )
            link = tempmail.find_link(message, VERIFY_LINK)
            assert link is not None
            await self._run("reg", ["--scripted", "--verify", state, link])
        credentials = AccountCredentials(email=mailbox.address, password=password)
        return CreatedAccount(credentials=credentials, mailbox=mailbox, quota=Quota(FREE_QUOTA, 0))

    async def quota(self, http: aiohttp.ClientSession, credentials: AccountCredentials) -> Quota:
        if _resolve_cli() == "megacmd":
            if not (credentials.email and credentials.password):
                raise ProviderError("Mega login requires email and password")
            if http is not None:
                api = MegaApi(http)
                await api.login(credentials.email, credentials.password)
                total, used = await api.quota()
                return Quota(total, used)
            ctx = _new_megacmd_env()
            try:
                await self._run_megacmd(ctx, "login", [credentials.email, credentials.password])
                _, out, err = await self._run_megacmd(ctx, "df", [])
                total, used = parse_megacmd_df(out + err)
                return Quota(total, used)
            finally:
                await self._close_megacmd(ctx)
        total = parse_size(await self._run("df", ["--total"], credentials=credentials))
        used = parse_size(await self._run("df", ["--used"], credentials=credentials))
        return Quota(total or None, used)

    async def ensure_folder(
        self, http: aiohttp.ClientSession, session: PartSession, path: str
    ) -> None:
        if _resolve_cli() == "megacmd":
            segments = split_remote(path)
            if not segments:
                return
            target = "/" + "/".join(segments)
            made: list[str] = session.state.setdefault("folders", [])
            if target in made:
                return
            ctx = await self._session_megacmd(session)
            try:
                await self._run_megacmd(ctx, "mkdir", ["-p", target])
            except ProviderError as exc:
                if "exist" not in str(exc).lower():
                    raise
            made.append(target)
            return

        made = session.state.setdefault("folders", [])
        current = "/Root"
        for segment in split_remote(path):
            current = f"{current}/{segment}"
            if current in made:
                continue
            try:
                await self._run("mkdir", [current], credentials=session.credentials)
            except ProviderError as exc:
                if "exist" not in str(exc).lower():
                    raise
            made.append(current)

    async def upload_file(
        self,
        http: aiohttp.ClientSession,
        session: PartSession,
        local_path: Path,
        remote_dir: str,
        remote_name: str,
        on_progress: ProgressCallback | None = None,
    ) -> str | None:
        size = local_path.stat().st_size

        def on_line(line: str) -> None:
            sent = parse_put_progress(line, size)
            if sent is not None and on_progress is not None:
                on_progress(sent)

        if _resolve_cli() == "megacmd":
            ctx = await self._session_megacmd(session)
            await self.ensure_folder(http, session, remote_dir)
            segments = split_remote(remote_dir)
            remote_folder = "/" + "/".join(segments) if segments else "/"
            remote_file = f"{remote_folder.rstrip('/')}/{remote_name}"
            code, _, _ = await self._run_megacmd(ctx, "ls", [remote_file], check=False)
            if code == 0:
                if on_progress is not None:
                    on_progress(size)
                return

            stage_dir: Path | None = None
            upload_path = local_path
            needs_rename = local_path.name != remote_name
            if needs_rename:
                stage_dir = Path(tempfile.mkdtemp(prefix="usr-mc-stage-"))
                staged = stage_dir / remote_name
                try:
                    os.link(local_path, staged)
                    upload_path = staged
                    needs_rename = False
                except OSError:
                    # Cross-filesystem source: upload as local_path.name and rename remotely.
                    pass
            try:
                await self._run_megacmd(
                    ctx,
                    "put",
                    ["-c", str(upload_path), remote_folder],
                    timeout=UPLOAD_TIMEOUT,
                    on_line=on_line,
                )
                if needs_rename:
                    uploaded_remote = f"{remote_folder.rstrip('/')}/{upload_path.name}"
                    await self._run_megacmd(ctx, "mv", [uploaded_remote, remote_file])
            finally:
                if stage_dir is not None:
                    shutil.rmtree(stage_dir, ignore_errors=True)
            if on_progress is not None:
                on_progress(local_path.stat().st_size)
            return

        await self.ensure_folder(http, session, remote_dir)
        remote = "/Root/" + "/".join([*split_remote(remote_dir), remote_name])
        try:
            await self._run(
                "put",
                ["--disable-previews", "--path", remote, str(local_path)],
                credentials=session.credentials,
                timeout=UPLOAD_TIMEOUT,
                on_line=on_line,
            )
        except ProviderError as exc:
            # A resumed part may meet a file it uploaded before a crash.
            if "already exists" not in str(exc).lower():
                raise
        if on_progress is not None:
            on_progress(local_path.stat().st_size)

    async def delete_part(
        self, http: aiohttp.ClientSession, session: PartSession, files: list[str], root: str
    ) -> tuple[int, int]:
        """Delete the part's files and the folders that leaves empty."""
        credentials = session.credentials
        if not (credentials.email and credentials.password):
            raise ProviderError("Deleting from Mega needs the account's email and password")
        api = MegaApi(http)
        login = await api.login(credentials.email, credentials.password)
        return await api.delete_paths(login, files)

    async def delete_files(
        self, http: aiohttp.ClientSession, session: PartSession, files: list[RemoteFile]
    ) -> int:
        """Delete files by path; folders stay, gone files are skipped."""
        paths = ["/".join(split_remote(f.path)) for f in files]
        if not paths:
            return 0
        credentials = session.credentials
        if not (credentials.email and credentials.password):
            raise ProviderError("Deleting from Mega needs the account's email and password")
        api = MegaApi(http)
        login = await api.login(credentials.email, credentials.password)
        nodes = await api.nodes(login)
        targets = [node.handle for path in paths if (node := api.find_path(nodes, path)) is not None]
        await api._delete(targets)
        return len(targets)

    async def share_link(
        self, http: aiohttp.ClientSession, session: PartSession, path: str
    ) -> str | None:
        credentials = session.credentials
        if not (credentials.email and credentials.password):
            raise ProviderError("A Mega folder link needs the account's email and password")
        if _resolve_cli() == "megacmd":
            # Accounts made today keep share keys in ^!keys; a raw ``s2``
            # without them gets EAGAIN (-3) forever. MEGAcmd does it right.
            return await self._export_megacmd(session, path)
        api = MegaApi(http)
        login = await api.login(credentials.email, credentials.password)
        return await api.export_folder(login, "/".join(split_remote(path)))

    async def _export_megacmd(self, session: PartSession, path: str) -> str:
        segments = split_remote(path)
        if not segments:
            raise ProviderError("A Mega folder link needs a folder below the root")
        target = "/" + "/".join(segments)
        ctx = await self._session_megacmd(session)
        # -f accepts MEGA's copyright notice, shown before an account's first link.
        _, out, err = await self._run_megacmd(ctx, "export", ["-a", "-f", target], check=False)
        link = parse_export_link(out + err)
        if link is None:
            # Exported before (a retried part): print the existing link.
            _, out2, err2 = await self._run_megacmd(ctx, "export", [target], check=False)
            link = parse_export_link(out2 + err2)
        if link is None:
            _raise_cli_error("megacmd", "export", out, err)
            raise ProviderError(f"megacmd export printed no link for {target}")
        return link
