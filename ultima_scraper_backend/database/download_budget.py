"""A job's budget of bytes for new media, shared by all its download tasks.

Each task asks the writer to admit a page's not-yet-downloaded media before
fetching them (``claim``): media are admitted, in order, while the job's used
bytes are below its budget, and each admitted media adds its estimated size
(``media.size``, often 0 for DRM). Once the page lands, the task corrects the
total to the bytes actually written (``charge``). The writer serializes one
job's commands and the row is locked while it changes, so concurrent tasks on
any worker share one total. The last media admitted may take the total past
the budget; callers leave headroom for that.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

if TYPE_CHECKING:
    from ultima_scraper_db_archive.global_db import JobDownloadBudgetModel


def _model() -> type[JobDownloadBudgetModel]:
    from ultima_scraper_db_archive.global_db import JobDownloadBudgetModel

    return JobDownloadBudgetModel


def claim(session: Session, *, job_id: str, budget_bytes: int, media: list[list[int]]) -> dict[str, Any]:
    """Admit ``[[media_id, estimated_bytes], ...]`` in order while budget remains."""
    model = _model()
    statement = insert(model).values(job_id=job_id, budget_bytes=max(int(budget_bytes), 0))
    session.execute(
        statement.on_conflict_do_update(
            index_elements=[model.job_id],
            # Tasks of one job carry one budget; if they differ, the smaller holds.
            set_={"budget_bytes": func.least(model.budget_bytes, statement.excluded.budget_bytes)},
        )
    )
    budget, used = session.execute(
        select(model.budget_bytes, model.used_bytes)
        .where(model.job_id == job_id)
        .with_for_update()
    ).one()
    admitted: list[int] = []
    for media_id, estimate in media:
        if used >= budget:
            break
        admitted.append(int(media_id))
        used += max(int(estimate), 0)
    session.execute(
        update(model)
        .where(model.job_id == job_id)
        .values(used_bytes=used, updated_at=func.now())
    )
    return {"admitted": admitted, "used_bytes": int(used), "budget_bytes": int(budget)}


def charge(session: Session, *, job_id: str, delta: int) -> dict[str, Any]:
    """Correct the job's total by ``delta`` (actual minus estimated bytes)."""
    model = _model()
    used = session.execute(
        update(model)
        .where(model.job_id == job_id)
        .values(
            used_bytes=func.greatest(model.used_bytes + int(delta), 0),
            updated_at=func.now(),
        )
        .returning(model.used_bytes)
    ).scalar_one_or_none()
    return {"used_bytes": None if used is None else int(used)}


def apply(session: Session, payload: Mapping[str, Any]) -> dict[str, Any]:
    action = payload.get("action")
    if action == "claim":
        return claim(
            session,
            job_id=str(payload["job_id"]),
            budget_bytes=int(payload["budget_bytes"]),
            media=[[int(a), int(b)] for a, b in payload.get("media") or ()],
        )
    if action == "charge":
        return charge(session, job_id=str(payload["job_id"]), delta=int(payload["delta"]))
    raise ValueError(f"Unsupported download budget operation: {action}")
