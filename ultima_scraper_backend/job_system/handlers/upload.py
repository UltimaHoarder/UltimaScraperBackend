"""Task handler for ``upload`` tasks: one upload part each.

See :mod:`ultima_scraper_backend.uploads.runner`.
"""

from __future__ import annotations

from ..models import Task, TaskResult, TaskRunContext, TaskType, register_task_handler


async def upload_task_handler(task: Task, context: TaskRunContext) -> TaskResult:
    from ...uploads.runner import run_part

    part_id = int(task.payload_value("part_id"))
    outcome = await run_part(
        part_id, backend_id=context.context.get("backend_id"), redis=context.redis
    )
    spilled = outcome.get("spilled")
    new_tasks = [spilled["task"]] if spilled else []
    for child in new_tasks:
        child.job_id = task.job_id
    message = f"Part {task.payload_value('part_number')}: {outcome['status']}"
    if outcome.get("failures"):
        message += f", {outcome['failures']} file(s) failed"
    if spilled:
        message += f"; the rest moved to part {spilled['part_number']}"
    return TaskResult(
        success=True,
        output={key: value for key, value in outcome.items() if key != "spilled"},
        message=message,
        metrics={"failures": float(outcome.get("failures") or 0)},
        new_tasks=new_tasks,
    )


register_task_handler(TaskType.UPLOAD, upload_task_handler)
