"""Upload accounts kept in ``management.upload_accounts``.

Credentials are encrypted at rest by the column type and leave this module
only as :class:`AccountCredentials` for a provider call, or through
:func:`reveal_credentials` for the person holding the admin token.
Blocking: call from a thread.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from .providers import AccountCredentials, Quota
from .tempmail import Mailbox

# Statuses an account moves through.
CREATING = "creating"
PENDING_VERIFICATION = "pending_verification"
ACTIVE = "active"
FULL = "full"
DISABLED = "disabled"
ERROR = "error"
USABLE = frozenset({ACTIVE})
# An auto-created account still "creating" after this was lost with its process.
STALE_CREATION = timedelta(minutes=20)
# Bytes kept free on every account so rounding and metadata never overfill it.
RESERVE_BYTES = 64 * 1024**2


def _model() -> Any:
    from ultima_scraper_db_archive.global_db import UploadAccountModel

    return UploadAccountModel


@contextmanager
def session_scope() -> Iterator[Session]:
    from ultima_scraper_db_archive.global_db import global_session

    with global_session() as session:
        try:
            yield session
            session.commit()
        except Exception:
            session.rollback()
            raise


def free_bytes(row: Any) -> int | None:
    """Room left for uploads, or None when the account has no limit."""
    limits = [value for value in (row.quota_bytes, row.cap_bytes) if value]
    if not limits:
        return None
    return max(min(limits) - int(row.used_bytes or 0) - RESERVE_BYTES, 0)


def public(row: Any) -> dict[str, Any]:
    return {
        "id": row.id,
        "provider": row.provider,
        "label": row.label,
        "email": row.email,
        "origin": row.origin,
        "temp_mail_provider": row.temp_mail_provider,
        "status": row.status,
        "quota_bytes": row.quota_bytes,
        "used_bytes": int(row.used_bytes or 0),
        "cap_bytes": row.cap_bytes,
        "free_bytes": free_bytes(row),
        "has_password": bool(row.password),
        "has_token": bool(row.token),
        "last_synced_at": row.last_synced_at.isoformat() if row.last_synced_at else None,
        "last_error": row.last_error,
        "created_at": row.created_at.isoformat() if row.created_at else None,
    }


def _expire_stale_creations(session: Session) -> None:
    model = _model()
    session.execute(
        update(model)
        .where(
            model.status == CREATING,
            model.updated_at < datetime.now(UTC) - STALE_CREATION,
        )
        .values(status=ERROR, last_error="Account creation was interrupted")
    )


def list_accounts(provider: str | None = None) -> list[dict[str, Any]]:
    model = _model()
    with session_scope() as session:
        _expire_stale_creations(session)
        query = select(model).order_by(model.id)
        if provider:
            query = query.where(model.provider == provider)
        return [public(row) for row in session.execute(query).scalars()]


def get_public(account_id: int) -> dict[str, Any] | None:
    with session_scope() as session:
        row = session.get(_model(), account_id)
        return public(row) if row else None


def create(
    *,
    provider: str,
    label: str | None = None,
    email: str | None = None,
    password: str | None = None,
    token: str | None = None,
    cap_bytes: int | None = None,
    origin: str = "manual",
    status: str = ACTIVE,
    temp_mail_provider: str | None = None,
) -> int:
    model = _model()
    with session_scope() as session:
        row = model(
            provider=provider,
            label=label,
            email=email,
            password=password,
            token=token,
            cap_bytes=cap_bytes,
            origin=origin,
            status=status,
            temp_mail_provider=temp_mail_provider,
        )
        session.add(row)
        session.flush()
        return int(row.id)


EDITABLE = frozenset({"label", "email", "password", "token", "cap_bytes", "status"})


def edit(account_id: int, changes: dict[str, Any]) -> dict[str, Any] | None:
    unknown = set(changes) - EDITABLE
    if unknown:
        raise ValueError(f"Cannot change {', '.join(sorted(unknown))}")
    with session_scope() as session:
        row = session.get(_model(), account_id)
        if row is None:
            return None
        for key, value in changes.items():
            setattr(row, key, value)
        session.flush()
        return public(row)


def delete(account_id: int) -> bool:
    with session_scope() as session:
        row = session.get(_model(), account_id)
        if row is None:
            return False
        session.delete(row)
        return True


def credentials(account_id: int) -> tuple[str, AccountCredentials]:
    with session_scope() as session:
        row = session.get(_model(), account_id)
        if row is None:
            raise LookupError(f"No upload account {account_id}")
        return row.provider, AccountCredentials(
            email=row.email,
            password=row.password,
            token=row.token,
            remote_account_id=row.remote_account_id,
        )


def reveal_credentials(account_id: int) -> dict[str, Any] | None:
    with session_scope() as session:
        row = session.get(_model(), account_id)
        if row is None:
            return None
        mailbox = json.loads(row.temp_mail_credentials) if row.temp_mail_credentials else None
        return {
            "id": row.id,
            "provider": row.provider,
            "email": row.email,
            "password": row.password,
            "token": row.token,
            "temp_mail_provider": row.temp_mail_provider,
            "temp_mail": mailbox,
        }


def record_created(
    account_id: int,
    creds: AccountCredentials,
    mailbox: Mailbox | None,
    quota: Quota | None,
) -> None:
    with session_scope() as session:
        row = session.get(_model(), account_id)
        if row is None:
            return
        row.email = creds.email
        row.password = creds.password
        row.token = creds.token
        row.remote_account_id = creds.remote_account_id
        if mailbox is not None:
            row.temp_mail_provider = mailbox.provider
            row.temp_mail_credentials = json.dumps(
                {"address": mailbox.address, **mailbox.credentials}
            )
        if quota is not None:
            row.quota_bytes = quota.total
            row.used_bytes = quota.used
            row.last_synced_at = datetime.now(UTC)
        row.status = ACTIVE
        row.last_error = None


def record_quota(account_id: int, quota: Quota, remote_account_id: str | None = None) -> None:
    with session_scope() as session:
        row = session.get(_model(), account_id)
        if row is None:
            return
        row.quota_bytes = quota.total
        row.used_bytes = quota.used
        row.last_synced_at = datetime.now(UTC)
        if remote_account_id and not row.remote_account_id:
            row.remote_account_id = remote_account_id
        # A disabled account stays disabled; others follow their free space.
        if row.status in {ACTIVE, FULL, ERROR}:
            row.status = FULL if free_bytes(row) == 0 else ACTIVE
        row.last_error = None


def record_error(account_id: int, message: str, *, status: str | None = ERROR) -> None:
    with session_scope() as session:
        values: dict[str, Any] = {"last_error": message[:2000]}
        if status:
            values["status"] = status
        model = _model()
        session.execute(update(model).where(model.id == account_id).values(**values))


def add_used(account_id: int, delta: int) -> None:
    model = _model()
    with session_scope() as session:
        session.execute(
            update(model)
            .where(model.id == account_id)
            .values(used_bytes=model.used_bytes + int(delta))
        )


def usable(provider: str, account_ids: list[int] | None = None) -> list[dict[str, Any]]:
    model = _model()
    with session_scope() as session:
        query = select(model).where(model.provider == provider, model.status.in_(USABLE))
        # None: every usable account; a list (even empty) limits to it.
        if account_ids is not None:
            query = query.where(model.id.in_(account_ids))
        return [public(row) for row in session.execute(query.order_by(model.id)).scalars()]


def claim_unassigned(provider: str, exclude: set[int], need_bytes: int) -> int | None:
    """An active account outside ``exclude`` with room for ``need_bytes``."""
    model = _model()
    with session_scope() as session:
        rows = session.execute(
            select(model)
            .where(model.provider == provider, model.status.in_(USABLE))
            .order_by(model.id)
            .with_for_update(skip_locked=True)
        ).scalars()
        for row in rows:
            if row.id in exclude:
                continue
            room = free_bytes(row)
            if room is None or room >= need_bytes:
                return int(row.id)
    return None
