"""Loading one stage, or one workflow, with its related rows: one statement per table, sent together."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.persistence.columns import select_list
from stabilize.persistence.framing import read_together
from stabilize.persistence.postgres.converters import row_to_execution, row_to_stage, row_to_task
from stabilize.persistence.store import WorkflowNotFoundError

if TYPE_CHECKING:
    from stabilize.models.workflow import Workflow

_PIPELINE = select_list("pipeline_executions", "postgres")
_STAGE = select_list("stage_executions", "postgres")
_TASK = select_list("task_executions", "postgres")

ONE_STAGE = "FROM stage_executions WHERE id = %(id)s AND stabilize_tenant = %(tenant)s"
_OWNER = f"(SELECT execution_id {ONE_STAGE})"

STAGE_SQL = f"SELECT {_STAGE} {ONE_STAGE}"
STAGE_OWNER_SQL = (
    f"SELECT {_PIPELINE} FROM pipeline_executions WHERE id = {_OWNER} AND stabilize_tenant = %(tenant)s"
)


def related_sql(upstream_when: str = "TRUE") -> str:
    """The upstream stages of a stage, read while *upstream_when* holds, and its synthetic stages."""
    return (
        f"SELECT {_STAGE} FROM stage_executions WHERE execution_id = {_OWNER} "
        f"AND ((ref_id = ANY((SELECT requisite_stage_ref_ids {ONE_STAGE})::text[]) AND {upstream_when}) "
        "OR parent_stage_id = %(id)s) AND stabilize_tenant = %(tenant)s ORDER BY id"
    )


STAGE_TASKS_SQL = (
    f"SELECT {_TASK} FROM task_executions WHERE stage_id = ANY(ARRAY("
    f"SELECT id FROM stage_executions WHERE execution_id = {_OWNER} "
    "AND (id = %(id)s OR parent_stage_id = %(id)s) AND stabilize_tenant = %(tenant)s)) "
    "AND stabilize_tenant = %(tenant)s ORDER BY id ASC"
)

WORKFLOW_SQL = f"SELECT {_PIPELINE} FROM pipeline_executions WHERE id = %(id)s AND stabilize_tenant = %(tenant)s"


def workflow_rows_sql(when: str = "TRUE") -> tuple[str, str]:
    """The stages of a workflow and their tasks, read while *when* holds."""
    owned = f"stage_executions WHERE execution_id = %(id)s AND stabilize_tenant = %(tenant)s AND {when}"
    return (
        f"SELECT {_STAGE} FROM {owned} ORDER BY id",
        (
            f"SELECT {_TASK} FROM task_executions WHERE stage_id = ANY(ARRAY(SELECT id FROM {owned})) "
            "AND stabilize_tenant = %(tenant)s ORDER BY id ASC"
        ),
    )


def sent(conn: Any, statements: tuple[str, ...], key: dict[str, Any]) -> list[Any]:
    """A cursor for each of *statements*: sent together where the connection allows, one by one otherwise."""
    cursors = read_together(conn, [(statement, key) for statement in statements])
    if cursors is not None:
        return cursors
    cursors = []
    for statement in statements:
        cursor = conn.cursor()
        cursors.append(cursor)
        cursor.execute(statement, key)
    return cursors


def rows_of(conn: Any, statements: tuple[str, ...], key: dict[str, Any]) -> list[list[Any]]:
    """The rows of each of *statements*, sent as ``sent`` sends them."""
    cursors = sent(conn, statements, key)
    try:
        return [cursor.fetchall() for cursor in cursors]
    finally:
        for cursor in cursors:
            cursor.close()


def _attach_tasks(rows: list[Any], stages: dict[str, Any]) -> None:
    for row in rows:
        owner = stages.get(row["stage_id"])
        if owner is not None:
            task = row_to_task(row)
            task.stage = owner
            owner.tasks.append(task)


def assemble_stage(stage_id: str, rows: list[list[Any]]) -> Any:
    """The stage from the rows of its own, its owner, its related stages and their tasks."""
    stage_rows, owner_rows, related, task_rows = rows
    if not stage_rows:
        raise ValueError(f"Stage {stage_id} not found")
    stage = row_to_stage(stage_rows[0])
    loaded = {stage.id: stage}
    if owner_rows:
        execution = row_to_execution(owner_rows[0])
        stage.set_execution_strong(execution)
        upstream = [row_to_stage(r) for r in related if r["ref_id"] in stage.requisite_stage_ref_ids]
        synthetic = [row_to_stage(r) for r in related if r["parent_stage_id"] == stage.id]
        for related_stage in upstream + synthetic:
            related_stage.set_execution_strong(execution)
        execution.stages = [stage, *upstream, *synthetic]
        loaded.update({s.id: s for s in synthetic})
    _attach_tasks(task_rows, loaded)
    return stage


def load_stage(conn: Any, stage_id: str, tenant: str) -> Any:
    """The stage with its tasks, its workflow, its upstream stages and its synthetic stages with their tasks."""
    statements = (STAGE_SQL, STAGE_OWNER_SQL, related_sql(), STAGE_TASKS_SQL)
    return assemble_stage(stage_id, rows_of(conn, statements, {"id": stage_id, "tenant": tenant}))


def assemble_workflow(execution_id: str, rows: list[list[Any]]) -> Workflow:
    """The workflow from its row, its stage rows and their task rows."""
    workflow_rows, stage_rows, task_rows = rows
    if not workflow_rows:
        raise WorkflowNotFoundError(execution_id)
    execution = row_to_execution(workflow_rows[0])
    stages: dict[str, Any] = {}
    for stage_row in stage_rows:
        stage = row_to_stage(stage_row)
        stage.execution = execution
        stages[stage.id] = stage
    _attach_tasks(task_rows, stages)
    execution.stages = list(stages.values())
    return execution


def load_workflow(conn: Any, execution_id: str, tenant: str) -> Workflow:
    """The workflow with its stages and their tasks."""
    statements = (WORKFLOW_SQL, *workflow_rows_sql())
    return assemble_workflow(execution_id, rows_of(conn, statements, {"id": execution_id, "tenant": tenant}))
