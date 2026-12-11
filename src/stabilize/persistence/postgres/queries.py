"""Complex query operations for PostgreSQL persistence."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, cast

from stabilize.dag.merge import merge_ancestor_outputs, topological_order
from stabilize.persistence.columns import select_list
from stabilize.persistence.postgres.converters import (
    row_to_stage,
    row_to_task,
)
from stabilize.persistence.postgres.loads import rows_of
from stabilize.persistence.store.criteria import cursor_sql, order_sql, time_window_sql, version_sql

_STAGE = select_list("stage_executions", "postgres")
_TASK = select_list("task_executions", "postgres")

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from stabilize.models.stage import StageExecution
    from stabilize.models.workflow import Workflow
    from stabilize.persistence.store import WorkflowCriteria


def load_tasks_for_stages(cur: Any, stages: list[StageExecution], tenant: str) -> None:
    """Load tasks for a list of stages in a single query."""
    if not stages:
        return

    stage_map = {s.id: s for s in stages}
    stage_ids = list(stage_map.keys())

    # ORDER BY id ensures consistent task sequencing (ULID encodes creation time)
    cur.execute(
        f"""
        SELECT {_TASK} FROM task_executions
        WHERE stage_id = ANY(%(stage_ids)s) AND stabilize_tenant = %(tenant)s
        ORDER BY id ASC
        """,
        {"stage_ids": stage_ids, "tenant": tenant},
    )

    for row in cur.fetchall():
        task_row = cast("dict[str, Any]", row)
        task = row_to_task(task_row)
        stage_ref = stage_map.get(task_row["stage_id"])
        if stage_ref:
            task.stage = stage_ref
            stage_ref.tasks.append(task)


_REQUISITES_SQL = (
    "SELECT requisite_stage_ref_ids FROM stage_executions "
    "WHERE execution_id = %(execution_id)s AND ref_id = %(ref_id)s AND stabilize_tenant = %(tenant)s"
)
_UPSTREAM = "execution_id = %(execution_id)s AND ref_id = ANY(%(requisites)s) AND stabilize_tenant = %(tenant)s"
_DOWNSTREAM = (
    "execution_id = %(execution_id)s AND %(ref_id)s = ANY(requisite_stage_ref_ids) AND stabilize_tenant = %(tenant)s"
)
_SYNTHETIC = "execution_id = %(execution_id)s AND parent_stage_id = %(parent_id)s AND stabilize_tenant = %(tenant)s"
_GRAPH_SQL = (
    "SELECT ref_id, requisite_stage_ref_ids, outputs FROM stage_executions "
    "WHERE execution_id = %(execution_id)s AND stabilize_tenant = %(tenant)s"
)


def _stages_sql(where: str) -> str:
    return f"SELECT {_STAGE} FROM stage_executions WHERE {where} ORDER BY id"


def _tasks_sql(where: str) -> str:
    return (
        f"SELECT {_TASK} FROM task_executions WHERE stage_id = ANY(ARRAY("
        f"SELECT id FROM stage_executions WHERE {where})) AND stabilize_tenant = %(tenant)s ORDER BY id ASC"
    )


def _with_tasks(stage_rows: list[Any], task_rows: list[Any]) -> list[StageExecution]:
    stages = [row_to_stage(cast("dict[str, Any]", row)) for row in stage_rows]
    owners = {stage.id: stage for stage in stages}
    for row in task_rows:
        owner = owners.get(row["stage_id"])
        if owner is not None:
            task = row_to_task(cast("dict[str, Any]", row))
            task.stage = owner
            owner.tasks.append(task)
    return stages


def _stages_then_tasks(conn: Any, where: str, key: dict[str, Any]) -> list[StageExecution]:
    (stage_rows,) = rows_of(conn, (_stages_sql(where),), key)
    if not stage_rows:
        return []
    (task_rows,) = rows_of(conn, (_tasks_sql(where),), key)
    return _with_tasks(stage_rows, task_rows)


def get_upstream_stages(engine: Any, execution_id: str, stage_ref_id: str) -> list[StageExecution]:
    """Get upstream stages with tasks loaded."""
    key: dict[str, Any] = {"execution_id": execution_id, "ref_id": stage_ref_id, "tenant": engine.tenant}
    with engine.connection() as conn:
        (found,) = rows_of(conn, (_REQUISITES_SQL,), key)
        if not found or not found[0]["requisite_stage_ref_ids"]:
            return []
        key["requisites"] = list(found[0]["requisite_stage_ref_ids"])
        stage_rows, task_rows = rows_of(conn, (_stages_sql(_UPSTREAM), _tasks_sql(_UPSTREAM)), key)
        return _with_tasks(stage_rows, task_rows)


def get_downstream_stages(engine: Any, execution_id: str, stage_ref_id: str) -> list[StageExecution]:
    """Get downstream stages with tasks loaded."""
    key = {"execution_id": execution_id, "ref_id": stage_ref_id, "tenant": engine.tenant}
    with engine.connection() as conn:
        return _stages_then_tasks(conn, _DOWNSTREAM, key)


def get_synthetic_stages(engine: Any, execution_id: str, parent_stage_id: str) -> list[StageExecution]:
    """Get synthetic stages with tasks loaded."""
    key = {"execution_id": execution_id, "parent_id": parent_stage_id, "tenant": engine.tenant}
    with engine.connection() as conn:
        return _stages_then_tasks(conn, _SYNTHETIC, key)


def get_merged_ancestor_outputs(engine: Any, execution_id: str, stage_ref_id: str) -> dict[str, Any]:
    """Get merged outputs from all ancestor stages."""
    with engine.connection() as conn:
        (rows,) = rows_of(conn, (_GRAPH_SQL,), {"execution_id": execution_id, "tenant": engine.tenant})

    # Build graph in memory
    nodes: dict[str, dict[str, Any]] = {}
    for row in rows:
        ref_id = row["ref_id"]
        requisites = row["requisite_stage_ref_ids"]
        outputs_raw = row["outputs"]
        nodes[ref_id] = {
            "requisites": set(requisites or []),
            "outputs": (outputs_raw if isinstance(outputs_raw, dict) else json.loads(outputs_raw or "{}")),
        }

    if stage_ref_id not in nodes:
        return {}

    # Find ancestors via BFS
    ancestors = set()
    queue = [stage_ref_id]
    visited = {stage_ref_id}

    while queue:
        current = queue.pop(0)
        node = nodes.get(current)
        if not node:
            continue

        for req in node["requisites"]:
            if req not in visited:
                visited.add(req)
                ancestors.add(req)
                queue.append(req)

    requisites_of = {aid: set(nodes[aid]["requisites"]) for aid in ancestors}
    outputs_of = {aid: nodes[aid]["outputs"] for aid in ancestors}
    sorted_ancestors = topological_order(ancestors, requisites_of)

    return merge_ancestor_outputs(
        sorted_ancestors,
        outputs_of,
        requisites_of,
        stage_ref_id=stage_ref_id,
    )


def retrieve_by_pipeline_config_id(
    engine: Any,
    pipeline_config_id: str,
    criteria: WorkflowCriteria | None,
    retrieve_fn: Callable[[str], Workflow],
) -> Iterator[Workflow]:
    """Retrieve executions by pipeline config ID."""
    query = """
        SELECT id FROM pipeline_executions
        WHERE pipeline_config_id = %(config_id)s AND stabilize_tenant = %(tenant)s
    """
    params: dict[str, Any] = {"config_id": pipeline_config_id, "tenant": engine.tenant}

    if criteria and criteria.statuses:
        status_names = [s.name for s in criteria.statuses]
        query += " AND status = ANY(%(statuses)s)"
        params["statuses"] = status_names

    query += time_window_sql(criteria, params, "%")
    query += version_sql(criteria, params, "%")
    query += cursor_sql(criteria, params, "%")
    query += order_sql()

    if criteria and criteria.page_size:
        query += f" LIMIT {int(criteria.page_size)}"

    with engine.connection() as conn, conn.cursor() as cur:
        cur.execute(query, params)
        ids = [cast("dict[str, Any]", row)["id"] for row in cur.fetchall()]
    for execution_id in ids:
        yield retrieve_fn(execution_id)


def get_all_pending_workflows(
    engine: Any,
    criteria: WorkflowCriteria | None,
    retrieve_fn: Callable[[str], Workflow],
) -> Iterator[Workflow]:
    """Get all workflows matching criteria across all applications.

    Mirrors the SQLite implementation so crash recovery can find workflows
    without an application filter on either backend.
    """
    query = "SELECT id FROM pipeline_executions WHERE stabilize_tenant = %(tenant)s"
    params: dict[str, Any] = {"tenant": engine.tenant}

    if criteria and criteria.statuses:
        status_names = [s.name for s in criteria.statuses]
        query += " AND status = ANY(%(statuses)s)"
        params["statuses"] = status_names

    query += time_window_sql(criteria, params, "%")
    query += version_sql(criteria, params, "%")
    query += cursor_sql(criteria, params, "%")
    query += order_sql()

    if criteria and criteria.page_size:
        query += f" LIMIT {int(criteria.page_size)}"

    with engine.connection() as conn, conn.cursor() as cur:
        cur.execute(query, params)
        ids = [cast("dict[str, Any]", row)["id"] for row in cur.fetchall()]
    for execution_id in ids:
        yield retrieve_fn(execution_id)


def retrieve_by_application(
    engine: Any,
    application: str,
    criteria: WorkflowCriteria | None,
    retrieve_fn: Callable[[str], Workflow],
) -> Iterator[Workflow]:
    """Retrieve executions by application."""
    query = """
        SELECT id FROM pipeline_executions
        WHERE application = %(application)s AND stabilize_tenant = %(tenant)s
    """
    params: dict[str, Any] = {"application": application, "tenant": engine.tenant}

    if criteria and criteria.statuses:
        status_names = [s.name for s in criteria.statuses]
        query += " AND status = ANY(%(statuses)s)"
        params["statuses"] = status_names

    query += time_window_sql(criteria, params, "%")
    query += version_sql(criteria, params, "%")
    query += cursor_sql(criteria, params, "%")
    query += order_sql()

    if criteria and criteria.page_size:
        query += f" LIMIT {int(criteria.page_size)}"

    with engine.connection() as conn, conn.cursor() as cur:
        cur.execute(query, params)
        ids = [cast("dict[str, Any]", row)["id"] for row in cur.fetchall()]
    for execution_id in ids:
        yield retrieve_fn(execution_id)
