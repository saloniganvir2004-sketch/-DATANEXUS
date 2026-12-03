"""Topological DAG orchestrator with retries, checkpoints, and fault injection."""

import time
import uuid
from collections import defaultdict, deque
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from datanexus.core.exceptions import OrchestrationError
from datanexus.core.logging import get_logger
from datanexus.db.engine import get_session
from datanexus.db.models import AuditLog, CheckpointState, PipelineRun, TaskExecution

logger = get_logger("orchestration.dag")


@dataclass
class DAGTask:
    """Single task node inside a DATANEXUS pipeline DAG."""

    name: str
    fn: Callable[[dict[str, Any]], dict[str, Any]]
    depends_on: list[str] = field(default_factory=list)
    max_retries: int = 2
    retry_backoff_seconds: float = 0.25


def topological_sort(tasks: list[DAGTask]) -> list[DAGTask]:
    """Order DAG tasks topologically and reject dependency cycles."""
    by_name = {t.name: t for t in tasks}
    indegree: dict[str, int] = {t.name: 0 for t in tasks}
    children: dict[str, list[str]] = defaultdict(list)

    for t in tasks:
        for dep in t.depends_on:
            if dep not in by_name:
                raise OrchestrationError(
                    f"Task '{t.name}' depends on unknown task '{dep}'."
                )
            indegree[t.name] += 1
            children[dep].append(t.name)

    queue: deque[str] = deque([name for name, deg in indegree.items() if deg == 0])
    ordered: list[DAGTask] = []
    while queue:
        curr = queue.popleft()
        ordered.append(by_name[curr])
        for child in children[curr]:
            indegree[child] -= 1
            if indegree[child] == 0:
                queue.append(child)

    if len(ordered) != len(tasks):
        raise OrchestrationError("Cycle detected in pipeline DAG definition.")
    return ordered


class DAGRunner:
    """Executes DAG tasks in topological order with retries, checkpoints, and metrics."""

    def execute(
        self,
        *,
        pipeline_name: str,
        tasks: list[DAGTask],
        trigger_type: str = "manual",
        params: dict[str, Any] | None = None,
        inject_failure_task: str | None = None,
        skip_tasks: set[str] | None = None,
        recovered_from_run_id: str | None = None,
    ) -> dict[str, Any]:
        ordered_tasks = topological_sort(tasks)
        run_id = f"run_{uuid.uuid4().hex[:12]}"
        started_at = datetime.now(UTC)
        t0 = time.perf_counter()

        context: dict[str, Any] = {
            "run_id": run_id,
            "pipeline_name": pipeline_name,
            "params": params or {},
            "task_outputs": {},
            "records_in": 0,
            "records_out": 0,
            "records_rejected": 0,
            "quality_scores": [],
        }

        with get_session() as session:
            session.add(
                PipelineRun(
                    run_id=run_id,
                    pipeline_name=pipeline_name,
                    trigger_type=trigger_type,
                    status="running",
                    started_at=started_at,
                    config_snapshot={
                        "params": params or {},
                        "inject_failure_task": inject_failure_task,
                        "recovered_from_run_id": recovered_from_run_id,
                    },
                )
            )

        task_results: list[dict[str, Any]] = []
        overall_status = "success"
        run_error: str | None = None
        skipped_set = skip_tasks or set()

        for task in ordered_tasks:
            ckpt_key = f"pipeline:{pipeline_name}:{task.name}"
            if task.name in skipped_set:
                with get_session() as session:
                    session.add(
                        TaskExecution(
                            run_id=run_id,
                            task_name=task.name,
                            depends_on=task.depends_on,
                            status="skipped_checkpoint",
                            attempt=0,
                            max_retries=task.max_retries,
                            finished_at=datetime.now(UTC),
                            duration_ms=0.0,
                            checkpoint_key=ckpt_key,
                            logs="Skipped via checkpoint resume (upstream already completed).",
                        )
                    )
                task_results.append(
                    {
                        "task_name": task.name,
                        "status": "skipped_checkpoint",
                        "duration_ms": 0.0,
                    }
                )
                continue

            if overall_status == "failed":
                with get_session() as session:
                    session.add(
                        TaskExecution(
                            run_id=run_id,
                            task_name=task.name,
                            depends_on=task.depends_on,
                            status="upstream_failed",
                            attempt=0,
                            max_retries=task.max_retries,
                            finished_at=datetime.now(UTC),
                            duration_ms=0.0,
                            checkpoint_key=ckpt_key,
                            logs="Skipped because an upstream dependency failed.",
                        )
                    )
                task_results.append(
                    {
                        "task_name": task.name,
                        "status": "upstream_failed",
                        "duration_ms": 0.0,
                    }
                )
                continue

            task_start = datetime.now(UTC)
            task_t0 = time.perf_counter()
            attempt = 0
            succeeded = False
            last_err = ""
            output: dict[str, Any] = {}

            while attempt <= task.max_retries:
                attempt += 1
                try:
                    if inject_failure_task and task.name == inject_failure_task:
                        raise OrchestrationError(
                            f"Injected fault in task '{task.name}' for recovery experiment."
                        )
                    output = task.fn(context)
                    succeeded = True
                    break
                except Exception as exc:  # noqa: BLE001 - retry all task failures
                    last_err = str(exc)
                    logger.warning(
                        "dag_task_attempt_failed",
                        run_id=run_id,
                        task=task.name,
                        attempt=attempt,
                        error=last_err,
                    )
                    if attempt <= task.max_retries:
                        time.sleep(task.retry_backoff_seconds * attempt)

            task_ms = round((time.perf_counter() - task_t0) * 1000.0, 2)
            task_finish = datetime.now(UTC)

            if succeeded:
                context["task_outputs"][task.name] = output
                rec_count = int(
                    output.get("records_out")
                    or output.get("records_ingested")
                    or output.get("output_rows")
                    or output.get("events_valid")
                    or 0
                )
                context["records_in"] += int(
                    output.get("records_read") or output.get("input_rows") or 0
                )
                context["records_out"] += rec_count
                context["records_rejected"] += int(
                    output.get("rejected_records") or output.get("events_dlq") or 0
                )
                if "quality_score" in output and output["quality_score"] is not None:
                    context["quality_scores"].append(float(output["quality_score"]))

                with get_session() as session:
                    session.add(
                        TaskExecution(
                            run_id=run_id,
                            task_name=task.name,
                            depends_on=task.depends_on,
                            status="success",
                            attempt=attempt,
                            max_retries=task.max_retries,
                            started_at=task_start,
                            finished_at=task_finish,
                            duration_ms=task_ms,
                            records_processed=rec_count,
                            checkpoint_key=ckpt_key,
                            logs=f"Completed cleanly in {task_ms} ms on attempt {attempt}.",
                        )
                    )
                    ckpt = session.get(CheckpointState, ckpt_key)
                    state_payload = {
                        "last_run_id": run_id,
                        "status": "success",
                        "duration_ms": task_ms,
                    }
                    if ckpt is None:
                        session.add(
                            CheckpointState(
                                checkpoint_key=ckpt_key,
                                component="orchestration",
                                dataset_name=pipeline_name,
                                last_batch_id=run_id,
                                state_json=state_payload,
                            )
                        )
                    else:
                        ckpt.last_batch_id = run_id
                        ckpt.state_json = state_payload

                task_results.append(
                    {
                        "task_name": task.name,
                        "status": "success",
                        "attempt": attempt,
                        "duration_ms": task_ms,
                        "output": output,
                    }
                )
            else:
                overall_status = "failed"
                run_error = (
                    f"Task '{task.name}' failed after {attempt} attempt(s): {last_err}"
                )
                with get_session() as session:
                    session.add(
                        TaskExecution(
                            run_id=run_id,
                            task_name=task.name,
                            depends_on=task.depends_on,
                            status="failed",
                            attempt=attempt,
                            max_retries=task.max_retries,
                            started_at=task_start,
                            finished_at=task_finish,
                            duration_ms=task_ms,
                            checkpoint_key=ckpt_key,
                            error_message=last_err,
                            logs=run_error,
                        )
                    )
                task_results.append(
                    {
                        "task_name": task.name,
                        "status": "failed",
                        "attempt": attempt,
                        "duration_ms": task_ms,
                        "error": last_err,
                    }
                )

        total_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        finished_at = datetime.now(UTC)
        avg_quality = (
            round(sum(context["quality_scores"]) / len(context["quality_scores"]), 2)
            if context["quality_scores"]
            else None
        )

        with get_session() as session:
            run_row = session.get(PipelineRun, run_id)
            if run_row:
                run_row.status = overall_status
                run_row.finished_at = finished_at
                run_row.duration_ms = total_ms
                run_row.records_in = context["records_in"]
                run_row.records_out = context["records_out"]
                run_row.records_rejected = context["records_rejected"]
                run_row.quality_score = avg_quality
                run_row.error_message = run_error
            session.add(
                AuditLog(
                    actor="dag_runner",
                    action=f"execute_pipeline:{pipeline_name}",
                    resource=run_id,
                    status=overall_status,
                    details={"duration_ms": total_ms, "trigger_type": trigger_type},
                )
            )

        return {
            "run_id": run_id,
            "pipeline_name": pipeline_name,
            "trigger_type": trigger_type,
            "status": overall_status,
            "duration_ms": total_ms,
            "records_in": context["records_in"],
            "records_out": context["records_out"],
            "records_rejected": context["records_rejected"],
            "quality_score": avg_quality,
            "error_message": run_error,
            "tasks": task_results,
        }
