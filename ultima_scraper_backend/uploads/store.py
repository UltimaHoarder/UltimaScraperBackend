"""Uploads, parts and files in ``management``, and the job that runs them.

Creating an upload writes its rows and a durable job with one ``upload``
task per part in one transaction, so a job never exists without its rows.
Blocking: call from a thread.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import delete, func, select, update

from ..job_system.models import Job, Task, TaskType
from .accounts import session_scope
from .encoding import EncodeOptions
from .estimate import UploadFilters
from .layout import render_directory
from .planner import Plan, PlannedPart, remote_location

# Part and file states.
PENDING = "pending"
RUNNING = "running"
DONE = "done"
FAILED = "failed"
SKIPPED = "skipped"
SPILLED = "spilled"
COMPLETED = "completed"
COMPLETED_WITH_ERRORS = "completed_with_errors"
CANCELLED = "cancelled"
# Upload states while it is removed; a part whose host files are gone.
DELETING = "deleting"
DELETE_FAILED = "delete_failed"
DELETED = "deleted"
REMOVING = frozenset({DELETING, DELETE_FAILED})
TERMINAL_PARTS = frozenset({COMPLETED, COMPLETED_WITH_ERRORS, FAILED, CANCELLED, SPILLED, "deleted"})
# Parts never run again; cancelled and failed ones resume when handed out.
FINISHED_PARTS = frozenset({COMPLETED, COMPLETED_WITH_ERRORS, SPILLED, "deleted"})
# Key in a part's remote_state naming the run that owns it now.
RUNNER_KEY = "runner"
# Key in a part's remote_state naming the job its current task belongs to.
JOB_KEY = "job"
JOB_TYPE = "upload"


def _models() -> tuple[Any, Any, Any]:
    from ultima_scraper_db_archive.global_db import UploadFileModel, UploadJobModel, UploadPartModel

    return UploadJobModel, UploadPartModel, UploadFileModel


def part_task(
    *,
    upload_job_id: int,
    part_id: int,
    part_number: int,
    site: str,
    user_id: int,
    username: str,
    provider: str,
    encode: EncodeOptions | None,
    backend_id: str | None,
) -> Task:
    capabilities = [f"upload:{provider}"]
    if encode is not None:
        capabilities.extend(encode.capabilities())
    if backend_id:
        capabilities.append(f"backend:{backend_id}")
    return Task(
        user_id=user_id,
        user_username=username,
        site_name=site,
        task_type=TaskType.UPLOAD,
        # Distinct per part so the parts of one performer never deduplicate.
        content_type=f"upload-part-{part_id}",
        capabilities=capabilities,
        # Parts resume where they stopped, so retrying costs little.
        max_attempts=20,
        payload={"upload_job_id": upload_job_id, "part_id": part_id, "part_number": part_number},
    )


def _insert_part(session: Any, upload_job_id: int, part: PlannedPart, backend_id: str | None) -> Any:
    _, part_model, _ = _models()
    row = part_model(
        upload_job_id=upload_job_id,
        part_number=part.number,
        account_id=part.account_id,
        backend_id=backend_id,
        planned_bytes=part.planned_bytes,
        file_count=len(part.files),
        status=PENDING,
    )
    session.add(row)
    session.flush()
    return row


def create_upload(
    plan: Plan,
    *,
    filters: UploadFilters,
    encode: EncodeOptions | None,
    backend_ids: list[str] | None,
    options: dict[str, Any],
) -> dict[str, Any]:
    from ..database.task_admission import create_task_plan

    job_model, _, file_model = _models()
    if not plan.result.parts:
        raise ValueError("Nothing to upload: no planned files")
    with session_scope() as session:
        upload = job_model(
            provider=plan.provider,
            site=plan.site,
            user_id=plan.user_id,
            username=plan.username,
            filters=filters.model_dump(),
            directory_format=plan.directory_format,
            encode=encode.model_dump() if encode is not None and encode.enabled else None,
            options=options,
            status=PENDING,
            planned_bytes=sum(p.planned_bytes for p in plan.result.parts),
        )
        session.add(upload)
        session.flush()
        tasks: list[Task] = []
        for index, part in enumerate(plan.result.parts):
            backend_id = backend_ids[index % len(backend_ids)] if backend_ids else None
            row = _insert_part(session, upload.id, part, backend_id)
            session.add_all(
                file_model(
                    upload_job_id=upload.id,
                    part_id=row.id,
                    site=plan.site,
                    media_id=item.media_id,
                    content_type=item.content_type,
                    content_value=item.content_value,
                    media_type=item.media_type,
                    local_path=item.local_path,
                    remote_path="/".join(
                        remote_location(
                            plan.directory_format,
                            site=plan.site,
                            user_id=plan.user_id,
                            username=plan.username,
                            item=item,
                            part=part.number,
                        )
                    ),
                    source_bytes=item.source_bytes,
                    upload_bytes=item.upload_bytes,
                    encoded=item.encode,
                    status=PENDING,
                )
                for item in part.files
            )
            task = part_task(
                upload_job_id=upload.id,
                part_id=row.id,
                part_number=part.number,
                site=plan.site,
                user_id=plan.user_id,
                username=plan.username,
                provider=plan.provider,
                encode=encode,
                backend_id=backend_id,
            )
            row.task_id = task.task_id
            tasks.append(task)
        job = Job.create(
            name=f"Upload {plan.username} to {plan.provider.title()}",
            created_by="uploads",
            tasks=tasks,
            metadata={"upload_job_id": upload.id, "job_kind": JOB_TYPE},
        )
        upload.job_id = job.job_id
        for part_row in session.execute(
            select(_models()[1]).where(_models()[1].upload_job_id == upload.id)
        ).scalars():
            part_row.remote_state = {**(part_row.remote_state or {}), JOB_KEY: job.job_id}
        session.flush()
        create_task_plan(
            session,
            job_id=job.job_id,
            job_type=JOB_TYPE,
            site=plan.site,
            job_config=job.to_config(include_task_ids=False).to_dict(),
            args_payload={},
            tasks=tasks,
            batch_size=max(len(tasks), 1),
            max_bytes=2 * 1024 * 1024,
        )
        return {"id": upload.id, "job_id": job.job_id, "parts": len(tasks)}


# ------------------------------------------------------------------- reading


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


def _part_view(part: Any, counts: dict[str, int]) -> dict[str, Any]:
    uploaded = int(part.uploaded_bytes or 0)
    # Completed parts uploaded every file; reconcile older rows whose planned_bytes
    # kept pre-encode estimates.
    planned = uploaded if part.status == COMPLETED else int(part.planned_bytes or 0)
    return {
        "id": part.id,
        "part_number": part.part_number,
        "account_id": part.account_id,
        "backend_id": part.backend_id,
        "task_id": part.task_id,
        "planned_bytes": planned,
        "uploaded_bytes": uploaded,
        "file_count": int(part.file_count or 0),
        "files": counts,
        "remote_root": part.remote_root,
        "share_link": part.share_link,
        # Names of the metadata files uploaded beside this part's media (part 1).
        "metadata_files": [
            str(f.get("path", "")).rsplit("/", 1)[-1]
            for f in ((part.remote_state or {}).get("metadata") or {}).get("files", [])
        ],
        "status": part.status,
        "error": part.error,
        "updated_at": _iso(part.updated_at),
    }


def overall_status(parts: list[Any]) -> str:
    states = {p.status for p in parts if p.status != SPILLED}
    if not states:
        return PENDING
    if states <= {COMPLETED}:
        return COMPLETED
    if states <= TERMINAL_PARTS:
        if CANCELLED in states:
            return CANCELLED
        return FAILED if states == {FAILED} else COMPLETED_WITH_ERRORS
    if RUNNING in states or states & TERMINAL_PARTS:
        return RUNNING
    return PENDING


def _job_view(upload: Any, parts: list[Any], counts: dict[int, dict[str, int]]) -> dict[str, Any]:
    part_views = [_part_view(p, counts.get(p.id, {})) for p in parts]
    return {
        "id": upload.id,
        "job_id": upload.job_id,
        "provider": upload.provider,
        "site": upload.site,
        "user_id": upload.user_id,
        "username": upload.username,
        "filters": upload.filters,
        "directory_format": upload.directory_format,
        "encode": upload.encode,
        "options": upload.options,
        "status": upload.status if upload.status in REMOVING else (overall_status(parts) if parts else upload.status),
        "planned_bytes": sum(
            pv["planned_bytes"] for p, pv in zip(parts, part_views, strict=True) if p.status != SPILLED
        ),
        "uploaded_bytes": sum(pv["uploaded_bytes"] for pv in part_views),
        "error": upload.error,
        "created_at": _iso(upload.created_at),
        "updated_at": _iso(upload.updated_at),
        "finished_at": _iso(upload.finished_at),
        "parts": part_views,
    }


def _file_counts(session: Any, part_ids: list[int]) -> dict[int, dict[str, int]]:
    _, _, file_model = _models()
    counts: dict[int, dict[str, int]] = {}
    if not part_ids:
        return counts
    for part_id, status, count in session.execute(
        select(file_model.part_id, file_model.status, func.count())
        .where(file_model.part_id.in_(part_ids))
        .group_by(file_model.part_id, file_model.status)
    ).all():
        counts.setdefault(int(part_id), {})[str(status)] = int(count)
    return counts


def get_upload(upload_id: int) -> dict[str, Any] | None:
    job_model, part_model, _ = _models()
    with session_scope() as session:
        upload = session.get(job_model, upload_id)
        if upload is None:
            return None
        parts = list(
            session.execute(
                select(part_model).where(part_model.upload_job_id == upload_id).order_by(part_model.part_number)
            ).scalars()
        )
        return _job_view(upload, parts, _file_counts(session, [p.id for p in parts]))


def list_uploads(*, limit: int = 50, offset: int = 0, site: str | None = None, user_id: int | None = None) -> dict[str, Any]:
    job_model, part_model, _ = _models()
    with session_scope() as session:
        query = select(job_model)
        if site:
            query = query.where(job_model.site == site)
        if user_id is not None:
            query = query.where(job_model.user_id == user_id)
        total = session.execute(select(func.count()).select_from(query.subquery())).scalar_one()
        uploads = list(session.execute(query.order_by(job_model.id.desc()).limit(limit).offset(offset)).scalars())
        ids = [u.id for u in uploads]
        parts: dict[int, list[Any]] = {}
        if ids:
            for part in session.execute(
                select(part_model).where(part_model.upload_job_id.in_(ids)).order_by(part_model.part_number)
            ).scalars():
                parts.setdefault(part.upload_job_id, []).append(part)
        counts = _file_counts(session, [p.id for group in parts.values() for p in group])
        return {
            "total": int(total),
            "items": [_job_view(u, parts.get(u.id, []), counts) for u in uploads],
        }


def list_files(upload_id: int, *, part_id: int | None = None, status: str | None = None, limit: int = 200, offset: int = 0) -> list[dict[str, Any]]:
    _, _, file_model = _models()
    with session_scope() as session:
        query = select(file_model).where(file_model.upload_job_id == upload_id)
        if part_id is not None:
            query = query.where(file_model.part_id == part_id)
        if status:
            query = query.where(file_model.status == status)
        return [
            {
                "id": f.id,
                "part_id": f.part_id,
                "media_id": f.media_id,
                "content_type": f.content_type,
                "content_value": f.content_value,
                "media_type": f.media_type,
                "local_path": f.local_path,
                "remote_path": f.remote_path,
                "source_bytes": f.source_bytes,
                "upload_bytes": f.upload_bytes,
                "encoded": f.encoded,
                "encode_info": f.encode_info,
                "status": f.status,
                "error": f.error,
            }
            for f in session.execute(query.order_by(file_model.id).limit(limit).offset(offset)).scalars()
        ]


# ----------------------------------------------------- runner bookkeeping


def load_part(part_id: int) -> dict[str, Any] | None:
    job_model, part_model, _ = _models()
    with session_scope() as session:
        part = session.get(part_model, part_id)
        if part is None:
            return None
        upload = session.get(job_model, part.upload_job_id)
        return {
            "part": {
                "id": part.id,
                "part_number": part.part_number,
                "account_id": part.account_id,
                "backend_id": part.backend_id,
                "status": part.status,
                "remote_state": dict(part.remote_state or {}),
                "uploaded_bytes": int(part.uploaded_bytes or 0),
            },
            "upload": {
                "id": upload.id,
                "job_id": upload.job_id,
                "provider": upload.provider,
                "site": upload.site,
                "user_id": upload.user_id,
                "username": upload.username,
                "directory_format": upload.directory_format,
                "encode": upload.encode,
                "options": dict(upload.options or {}),
                "status": upload.status,
            },
        }


def pending_files(part_id: int) -> list[dict[str, Any]]:
    _, _, file_model = _models()
    with session_scope() as session:
        return [
            {
                "id": f.id,
                "media_id": f.media_id,
                "local_path": f.local_path,
                "remote_path": f.remote_path,
                "source_bytes": int(f.source_bytes),
                "upload_bytes": int(f.upload_bytes or f.source_bytes),
                "encoded": bool(f.encoded),
                "content_type": f.content_type,
                "content_value": f.content_value,
                "media_type": f.media_type,
            }
            for f in session.execute(
                select(file_model)
                .where(file_model.part_id == part_id, file_model.status.in_([PENDING, RUNNING, FAILED]))
                .order_by(file_model.id)
            ).scalars()
        ]


def update_part(part_id: int, **values: Any) -> None:
    _, part_model, _ = _models()
    with session_scope() as session:
        session.execute(update(part_model).where(part_model.id == part_id).values(**values))


def update_part_if_current(part_id: int, token: str, **values: Any) -> bool:
    """Update the part only while run ``token`` still owns it. False otherwise."""
    _, part_model, _ = _models()
    with session_scope() as session:
        result = session.execute(
            update(part_model)
            .where(part_model.id == part_id, part_model.remote_state[RUNNER_KEY].astext == token)
            .values(**values)
        )
        return bool(result.rowcount)


def add_part_bytes(part_id: int, delta: int) -> None:
    _, part_model, _ = _models()
    with session_scope() as session:
        session.execute(
            update(part_model)
            .where(part_model.id == part_id)
            .values(uploaded_bytes=part_model.uploaded_bytes + int(delta))
        )


def update_file(file_id: int, **values: Any) -> None:
    _, part_model, file_model = _models()
    with session_scope() as session:
        if "upload_bytes" not in values:
            session.execute(update(file_model).where(file_model.id == file_id).values(**values))
            return
        row = session.get(file_model, file_id)
        if row is None:
            return
        for key, val in values.items():
            setattr(row, key, val)
        session.flush()
        total = session.execute(
            select(
                func.coalesce(
                    func.sum(func.coalesce(file_model.upload_bytes, file_model.source_bytes)),
                    0,
                )
            ).where(file_model.part_id == row.part_id)
        ).scalar_one()
        session.execute(
            update(part_model).where(part_model.id == row.part_id).values(planned_bytes=int(total))
        )


def spill(part_id: int, file_ids: list[int], *, account_id: int | None) -> dict[str, Any]:
    """Move ``file_ids`` from a part that ran out of room to another part.

    That is the upload's finished part on ``account_id`` when there is one
    (it runs again for just these files), otherwise a new part."""
    job_model, part_model, file_model = _models()
    with session_scope() as session:
        source = session.get(part_model, part_id)
        upload = session.get(job_model, source.upload_job_id)
        last = session.execute(
            select(func.max(part_model.part_number)).where(part_model.upload_job_id == upload.id)
        ).scalar_one()
        moved = list(
            session.execute(select(file_model).where(file_model.id.in_(file_ids))).scalars()
        )
        planned = sum(int(f.upload_bytes or f.source_bytes) for f in moved)
        job_key = (source.remote_state or {}).get(JOB_KEY) or upload.job_id
        # A finished part of this upload on the same account takes the files:
        # same folder, same link, so a new part number would only repeat it.
        row = None
        if account_id is not None:
            row = session.execute(
                select(part_model)
                .where(
                    part_model.upload_job_id == upload.id,
                    part_model.account_id == account_id,
                    part_model.id != source.id,
                    part_model.status.in_([COMPLETED, COMPLETED_WITH_ERRORS]),
                )
                .order_by(part_model.part_number)
                .limit(1)
                .with_for_update()
            ).scalar_one_or_none()
        if row is not None:
            # A completed part's own size is what it uploaded (encodes included).
            base = row.uploaded_bytes if row.status == COMPLETED else row.planned_bytes
            row.planned_bytes = int(base or 0) + planned
            row.file_count = int(row.file_count or 0) + len(moved)
            row.status = PENDING
            row.error = None
            row.remote_state = {**(row.remote_state or {}), JOB_KEY: job_key}
        else:
            row = part_model(
                upload_job_id=upload.id,
                part_number=int(last) + 1,
                account_id=account_id,
                backend_id=source.backend_id,
                planned_bytes=planned,
                file_count=len(moved),
                status=PENDING,
                # The overflow part's task joins the job of the part it came from.
                remote_state={JOB_KEY: job_key},
            )
            session.add(row)
            session.flush()
        for f in moved:
            f.part_id = row.id
            f.status = PENDING
            f.error = None
            if "{part}" in upload.directory_format:
                # Same layout, rendered for the overflow part's number.
                directory = render_directory(
                    upload.directory_format,
                    site=upload.site,
                    user_id=upload.user_id,
                    username=upload.username,
                    content_type=f.content_type,
                    content_value=f.content_value,
                    media_type=f.media_type,
                    part=row.part_number,
                )
                f.remote_path = f"{directory}/{f.remote_path.rsplit('/', 1)[-1]}"
        source.planned_bytes = max(int(source.planned_bytes or 0) - planned, 0)
        source.file_count = max(int(source.file_count or 0) - len(moved), 0)
        task = part_task(
            upload_job_id=upload.id,
            part_id=row.id,
            part_number=row.part_number,
            site=upload.site,
            user_id=upload.user_id,
            username=upload.username,
            provider=upload.provider,
            encode=EncodeOptions.model_validate(upload.encode) if upload.encode else None,
            backend_id=row.backend_id or source.backend_id,
        )
        row.task_id = task.task_id
        return {"part_id": row.id, "part_number": row.part_number, "task": task}


def finish_upload_if_done(upload_id: int) -> str | None:
    job_model, part_model, _ = _models()
    with session_scope() as session:
        upload = session.get(job_model, upload_id)
        parts = list(session.execute(select(part_model).where(part_model.upload_job_id == upload_id)).scalars())
        status = overall_status(parts)
        upload.status = status
        upload.planned_bytes = sum(int(p.planned_bytes or 0) for p in parts if p.status != SPILLED)
        upload.uploaded_bytes = sum(int(p.uploaded_bytes or 0) for p in parts)
        if status in {COMPLETED, COMPLETED_WITH_ERRORS, FAILED, CANCELLED}:
            upload.finished_at = upload.finished_at or datetime.now(UTC)
        return status


# ------------------------------------------------------------------ delete


def load_for_delete(upload_id: int) -> dict[str, Any] | None:
    """The upload's parts still to clean up, with what each put on its host."""
    job_model, part_model, file_model = _models()
    with session_scope() as session:
        upload = session.get(job_model, upload_id)
        if upload is None:
            return None
        parts = list(
            session.execute(
                select(part_model)
                .where(part_model.upload_job_id == upload_id, part_model.status != DELETED)
                .order_by(part_model.part_number)
            ).scalars()
        )
        files: dict[int, list[str]] = {}
        if parts:
            for part_id, remote_path in session.execute(
                select(file_model.part_id, file_model.remote_path).where(
                    file_model.part_id.in_([p.id for p in parts]),
                    # Running: it may have landed just before the job stopped.
                    file_model.status.in_([DONE, RUNNING]),
                )
            ).all():
                files.setdefault(int(part_id), []).append(str(remote_path))
        return {
            "id": upload.id,
            "job_id": upload.job_id,
            "job_ids": list((upload.options or {}).get("job_ids") or []),
            "provider": upload.provider,
            "status": upload.status,
            "parts": [
                {
                    "id": p.id,
                    "part_number": p.part_number,
                    "account_id": p.account_id,
                    "status": p.status,
                    "remote_root": p.remote_root,
                    "remote_state": dict(p.remote_state or {}),
                    "files": files.get(p.id, []),
                }
                for p in parts
            ],
        }


def set_upload_status(upload_id: int, status: str, *, error: str | None) -> None:
    job_model, _, _ = _models()
    with session_scope() as session:
        session.execute(update(job_model).where(job_model.id == upload_id).values(status=status, error=error))


def mark_part_deleted(part_id: int) -> None:
    update_part(part_id, status=DELETED, share_link=None, error=None)


def delete_upload_rows(upload_id: int) -> None:
    """Remove the upload; its parts and files go with it (ON DELETE CASCADE)."""
    job_model, _, _ = _models()
    with session_scope() as session:
        session.execute(delete(job_model).where(job_model.id == upload_id))


# ------------------------------------------------------------------ resume


# Ledger work states in which a part's task is still going to run.
ACTIVE_WORK_STATES = ("queued", "running")
# Plans whose tasks may still be admitted to the ledger.
OPEN_PLAN_STATES = ("staging", "preparing", "ready")


def resumable_parts(session: Any, upload_id: int) -> list[Any]:
    """Parts not finished whose task is no longer queued or running.

    A part's own status can say ``cancelled`` while a later attempt of its
    task still runs it, so the job ledger decides what is active."""
    from sqlalchemy import text

    _, part_model, _ = _models()
    parts = list(
        session.execute(
            select(part_model)
            .where(part_model.upload_job_id == upload_id, part_model.status.not_in(FINISHED_PARTS))
            .order_by(part_model.part_number)
        ).scalars()
    )
    task_ids = [p.task_id for p in parts if p.task_id]
    work: dict[str, str] = {}
    if task_ids:
        work = {
            str(task_id): str(state)
            for task_id, state in session.execute(
                text("SELECT task_id, state FROM management.execution_work WHERE task_id = ANY(:ids)"),
                {"ids": task_ids},
            )
        }
    # Tasks that have run at least once: a finished task's work row can be
    # archived away, leaving only its attempts.
    attempted: set[str] = set()
    if task_ids:
        attempted = {
            str(row[0])
            for row in session.execute(
                text("SELECT DISTINCT task_id FROM management.execution_attempts WHERE task_id = ANY(:ids)"),
                {"ids": task_ids},
            )
        }
    upload_job = session.get(_models()[0], upload_id)
    plan_states: dict[str, str] = {}

    def awaiting_admission(part: Any) -> bool:
        # A task not in the ledger yet still runs while its job's plan is open.
        job_id = (part.remote_state or {}).get(JOB_KEY) or (upload_job.job_id if upload_job else None)
        if not job_id:
            return False
        if job_id not in plan_states:
            plan_states[job_id] = str(
                session.execute(
                    text("SELECT status FROM management.mps_plans WHERE job_id = :j"), {"j": job_id}
                ).scalar_one_or_none()
            )
        return plan_states[job_id] in OPEN_PLAN_STATES

    stopped = []
    for part in parts:
        state = work.get(part.task_id or "")
        if state in ACTIVE_WORK_STATES or (
            state is None and part.task_id and part.task_id not in attempted and awaiting_admission(part)
        ):
            continue
        stopped.append(part)
    return stopped


def resume_upload(upload_id: int) -> dict[str, Any]:
    """Run an upload's stopped parts again as a new job; running parts are left alone."""
    from ..database.task_admission import create_task_plan

    job_model, _, _ = _models()
    with session_scope() as session:
        upload = session.get(job_model, upload_id)
        if upload is None:
            raise LookupError(f"No upload {upload_id}")
        if upload.status in REMOVING:
            raise ValueError("The upload is being deleted")
        parts = resumable_parts(session, upload_id)
        if not parts:
            return {"id": upload_id, "job_id": None, "parts": 0}
        encode = EncodeOptions.model_validate(upload.encode) if upload.encode else None
        tasks: list[Task] = []
        for part in parts:
            task = part_task(
                upload_job_id=upload.id,
                part_id=part.id,
                part_number=part.part_number,
                site=upload.site,
                user_id=upload.user_id,
                username=upload.username,
                provider=upload.provider,
                encode=encode,
                backend_id=part.backend_id,
            )
            part.task_id = task.task_id
            part.status = PENDING
            part.error = None
            tasks.append(task)
        job = Job.create(
            name=f"Resume: Upload {upload.username} to {upload.provider.title()}",
            created_by="uploads",
            tasks=tasks,
            metadata={"upload_job_id": upload.id, "job_kind": JOB_TYPE, "resume_of": upload.job_id},
        )
        for part in parts:
            part.remote_state = {**(part.remote_state or {}), JOB_KEY: job.job_id}
        # Every job of the upload, so deleting it can cancel them all.
        options = dict(upload.options or {})
        options["job_ids"] = [*options.get("job_ids", [upload.job_id] if upload.job_id else []), job.job_id]
        upload.options = options
        upload.job_id = job.job_id
        upload.status = RUNNING
        upload.finished_at = None
        session.flush()
        create_task_plan(
            session,
            job_id=job.job_id,
            job_type=JOB_TYPE,
            site=upload.site,
            job_config=job.to_config(include_task_ids=False).to_dict(),
            args_payload={},
            tasks=tasks,
            batch_size=len(tasks),
            max_bytes=2 * 1024 * 1024,
        )
        return {"id": upload.id, "job_id": job.job_id, "parts": len(tasks)}


# ------------------------------------------------------------------ metadata


def export_source(upload_id: int) -> dict[str, Any] | None:
    """The upload, its parts and every file, for the metadata export."""
    job_model, part_model, file_model = _models()
    with session_scope() as session:
        upload = session.get(job_model, upload_id)
        if upload is None:
            return None
        parts = list(
            session.execute(
                select(part_model)
                .where(part_model.upload_job_id == upload_id, part_model.status.notin_([SPILLED, DELETED]))
                .order_by(part_model.part_number)
            ).scalars()
        )
        numbers = {p.id: p.part_number for p in parts}
        roots = {p.id: p.remote_root for p in parts}
        files = [
            {
                "media_id": int(f.media_id),
                "part": numbers.get(f.part_id),
                "remote_root": roots.get(f.part_id),
                "remote_path": f.remote_path,
                "content_type": f.content_type,
                "content_value": f.content_value,
                "media_type": f.media_type,
                "size": int(f.upload_bytes or f.source_bytes or 0),
                "local_path": f.local_path,
                "source_bytes": int(f.source_bytes or 0),
                "uploaded": f.status == DONE,
                "encoded": bool(f.encoded),
            }
            for f in session.execute(
                select(file_model).where(file_model.upload_job_id == upload_id).order_by(file_model.id)
            ).scalars()
        ]
        return {
            "id": upload.id,
            "site": upload.site,
            "user_id": upload.user_id,
            "username": upload.username,
            "provider": upload.provider,
            "created_at": _iso(upload.created_at),
            "options": dict(upload.options or {}),
            "parts": [
                {"part": p.part_number, "id": p.id, "account_id": p.account_id, "remote_root": p.remote_root,
                 "share_link": p.share_link, "status": p.status, "remote_state": dict(p.remote_state or {})}
                for p in parts
            ],
            "files": files,
        }


METADATA_KEY = "metadata"
METADATA_CLAIM_KEY = "metadata_claim"
METADATA_ERROR = "No metadata: "
# A claim older than this is from a run that died; another may take over.
METADATA_CLAIM_SECONDS = 30 * 60


def first_part(session: Any, upload_id: int) -> Any:
    _, part_model, _ = _models()
    return session.execute(
        select(part_model)
        .where(part_model.upload_job_id == upload_id, part_model.status.notin_([SPILLED, DELETED]))
        .order_by(part_model.part_number)
        .limit(1)
        .with_for_update()
    ).scalar_one_or_none()


def claim_metadata(upload_id: int, token: str) -> bool:
    """Whether this run may write the upload's metadata now (one at a time)."""
    with session_scope() as session:
        part = first_part(session, upload_id)
        if part is None:
            return False
        state = dict(part.remote_state or {})
        claim = state.get(METADATA_CLAIM_KEY) or {}
        now = datetime.now(UTC).timestamp()
        if claim.get("token") and now - float(claim.get("at") or 0) < METADATA_CLAIM_SECONDS:
            return False
        state[METADATA_CLAIM_KEY] = {"token": token, "at": now}
        part.remote_state = state
        return True


def finish_metadata(upload_id: int, token: str, *, files: list[dict[str, Any]] | None, error: str | None) -> None:
    """Record the metadata upload on part 1 and release the claim.

    Success clears an earlier "No metadata" error; a failure marks part 1
    completed with errors."""
    _, _, file_model = _models()
    with session_scope() as session:
        part = first_part(session, upload_id)
        if part is None:
            return
        state = dict(part.remote_state or {})
        if (state.get(METADATA_CLAIM_KEY) or {}).get("token") == token:
            state.pop(METADATA_CLAIM_KEY, None)
        if files is not None:
            state[METADATA_KEY] = {"files": files, "at": datetime.now(UTC).isoformat()}
        part.remote_state = state
        if part.status not in {COMPLETED, COMPLETED_WITH_ERRORS}:
            return
        if error is not None:
            part.status = COMPLETED_WITH_ERRORS
            part.error = f"{METADATA_ERROR}{error}"[:2000]
        elif part.error and part.error.startswith(METADATA_ERROR):
            failed = session.execute(
                select(func.count()).where(file_model.part_id == part.id, file_model.status == FAILED)
            ).scalar_one()
            part.error = None
            part.status = COMPLETED_WITH_ERRORS if failed else COMPLETED
