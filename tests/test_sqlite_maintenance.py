from __future__ import annotations

import sqlite3
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

from stabilize import Workflow
from stabilize.persistence.sqlite import SqliteWorkflowStore
from stabilize.persistence.tenancy import EngineSchemaError
from tests.flow_engine import stage
from tests.mg_support import output, scratch_database, stabilize

FINISH = """
import sys
from stabilize import Workflow
from stabilize.events import SqliteEventStore
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.sqlite import SqliteWorkflowStore

url, tenant = sys.argv[1:]
store = SqliteWorkflowStore(url, create_tables=True, tenant=tenant)
SqliteEventStore(url, create_tables=True, tenant=tenant)
wf = Workflow.create(application="purge", name=tenant, stages=[])
wf.status, wf.start_time, wf.end_time = WorkflowStatus.SUCCEEDED, 1, 2
store.store(wf)
print(wf.id)
"""
EXISTS = """
import sys
from stabilize.persistence.sqlite import SqliteWorkflowStore

print(SqliteWorkflowStore(sys.argv[1], tenant=sys.argv[2]).exists(sys.argv[3]))
"""


RECORD = """
import sys
from stabilize import Workflow
from stabilize.events import EventBus, EventRecorder, PostgresEventStore, SqliteEventStore
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.factory import create_repository

url, tenant = sys.argv[1:]
sqlite = url.startswith("sqlite")
store = create_repository(url, create_tables=sqlite, tenant=tenant)
events = (SqliteEventStore if sqlite else PostgresEventStore)(url, create_tables=sqlite, tenant=tenant)
wf = Workflow.create(application="purge", name=tenant, stages=[])
EventRecorder(events, EventBus()).record_workflow_created(wf)
wf.status, wf.start_time, wf.end_time = WorkflowStatus.SUCCEEDED, 1, 2
store.store(wf)
"""


def _python(script: str, *args: str) -> str:
    done = subprocess.run([sys.executable, "-c", script, *args], capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, output(done)
    return done.stdout.strip()


@pytest.mark.parametrize(
    "command",
    [
        ("purge-workflows", "--completed-before-days", "0"),
        ("purge-events", "--older-than-days", "1"),
        ("prune-processed", "--older-than-hours", "0"),
        ("prune-signals",),
    ],
)
def test_maintenance_covers_every_tenant_of_a_sqlite_file(tmp_path: Path, command: tuple[str, ...]) -> None:
    url = f"sqlite:///{tmp_path / 'tenants.db'}"
    enabled = stabilize("mg-tenancy", "enable", "--db-url", url)
    assert enabled.returncode == 0, output(enabled)
    ids = {tenant: _python(FINISH, url, tenant) for tenant in ("acme", "globex", "initech")}
    done = stabilize(command[0], "--db-url", url, *command[1:], "--all-tenants")
    assert done.returncode == 0, output(done)
    left = {_python(EXISTS, url, tenant, wf_id) for tenant, wf_id in ids.items()}
    assert left == {str(command[0] != "purge-workflows")}, output(done)


@pytest.fixture(params=["sqlite", "postgres"])
def tenancy_url(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[str]:
    def enabled(url: str) -> str:
        done = stabilize("mg-tenancy", "enable", "--db-url", url)
        assert done.returncode == 0, output(done)
        return url

    if request.param == "sqlite":
        yield enabled(f"sqlite:///{tmp_path / 'events.db'}")
        return
    with scratch_database(request.getfixturevalue("postgres_container"), "mgpurgeev") as url:
        applied = stabilize("mg-up", "--db-url", url)
        assert applied.returncode == 0, output(applied)
        yield enabled(url)


def test_events_are_purged_after_the_workflows_of_their_tenant_are_gone(tenancy_url: str) -> None:
    for tenant in ("acme", "globex"):
        _python(RECORD, tenancy_url, tenant)
    where = ("--db-url", tenancy_url)
    gone = stabilize("purge-workflows", *where, "--completed-before-days", "0", "--all-tenants")
    assert gone.returncode == 0 and gone.stdout.count("Purged 1 completed") == 2, output(gone)
    bound = ("--before-sequence", "1000000")
    kept = stabilize("purge-events", *where, *bound, "--dry-run", "--tenant", "acme")
    assert "1 event(s)" in kept.stdout, output(kept)
    done = stabilize("purge-events", *where, *bound, "--all-tenants")
    assert done.returncode == 0, output(done)
    for tenant in ("acme", "globex"):
        assert f"Purged 1 event(s) below sequence 1000000 for tenant {tenant}" in done.stdout, output(done)


def test_a_file_of_an_older_release_is_told_how_to_upgrade(tmp_path: Path) -> None:
    path = tmp_path / "older.db"
    url = f"sqlite:///{path}"
    store = SqliteWorkflowStore(url, create_tables=True)
    store.store(Workflow.create(application="a", name="w", stages=[stage("a", "mark")]))
    store.close()
    with sqlite3.connect(path) as conn:
        conn.execute("DROP INDEX IF EXISTS idx_executions_tenant_config_version")
        conn.execute("ALTER TABLE pipeline_executions DROP COLUMN pipeline_config_hash_alg")
    with pytest.raises(EngineSchemaError, match="pipeline_config_hash_alg.*create_tables=True") as raised:
        SqliteWorkflowStore(url)
    assert "mg-up" not in str(raised.value) and "0.34" not in str(raised.value)
