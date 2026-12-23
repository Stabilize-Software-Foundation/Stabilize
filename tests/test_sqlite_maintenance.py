from __future__ import annotations

import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from stabilize import Workflow
from stabilize.persistence.sqlite import SqliteWorkflowStore
from stabilize.persistence.tenancy import EngineSchemaError
from tests.flow_engine import stage
from tests.mg_support import output, stabilize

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
