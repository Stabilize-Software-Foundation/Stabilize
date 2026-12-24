from __future__ import annotations

import subprocess
import sys
import time
from typing import Any

import pytest
from psycopg.conninfo import conninfo_to_dict

from stabilize import Workflow
from stabilize.cli.config import build_db_url, connection_params, parse_db_url
from stabilize.models.status import WorkflowStatus as S
from tests.flow_engine import stage


def _cli(*args: str) -> subprocess.CompletedProcess[str]:
    command = [sys.executable, "-m", "stabilize.cli.main", *args]
    return subprocess.run(command, capture_output=True, text=True, timeout=120)


COMMANDS = {
    "purge-workflows": ["--completed-before-days", "1", "--dry-run"],
    "prune-processed": [],
    "prune-signals": ["--dry-run"],
    "purge-events": ["--older-than-days", "1", "--dry-run"],
}


def _store_an_old_workflow(url: str, application: str) -> None:
    from stabilize.persistence.postgres import PostgresWorkflowStore

    wf = Workflow.create(application=application, name="old", stages=[stage("a", "mark")])
    wf.status = S.SUCCEEDED
    wf.end_time = int((time.time() - 10 * 86400) * 1000)
    store = PostgresWorkflowStore(url, schema="audit72")
    try:
        store.store(wf)
    finally:
        store.close()


@pytest.mark.parametrize("how", ["public", "url", "environment"])
@pytest.mark.parametrize("command", sorted(COMMANDS))
def test_a_maintenance_command_reaches_the_engine_schema(
    postgres_url: str, monkeypatch: Any, how: str, command: str
) -> None:
    url = postgres_url.replace("postgresql+psycopg://", "postgresql://")
    if how != "public":
        joiner = "&" if "?" in url else "?"
        target = f"{url}{joiner}schema=audit72"
        up = _cli("mg-up", "--db-url", target)
        assert up.returncode == 0, up.stdout[-400:] + up.stderr[-400:]
        if how == "url":
            url = target
        else:
            monkeypatch.setenv("MG_SCHEMA", "audit72")
    extra: list[str] = []
    if command == "purge-workflows" and how != "public":
        _store_an_old_workflow(postgres_url.replace("postgresql+psycopg://", "postgresql://"), f"old-{how}")
        extra = ["--application", f"old-{how}"]
    done = _cli(command, "--db-url", url, *COMMANDS[command], *extra)
    assert done.returncode == 0, (done.stdout[-300:] + done.stderr[-300:]).replace("\n", " | ")
    if extra:
        assert "1 completed workflow(s)" in done.stdout, f"the command read another schema: {done.stdout}"


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("postgres://h1/db?application_name=a@h2/x", {"host": "h1", "user": None}),
        ("postgres://h1:5432/db?application_name=a@h2/x", {"host": "h1", "port": 5432, "user": None}),
        ("postgres://u:p@h1:5432/db?application_name=a@h2/x", {"host": "h1", "user": "u", "password": "p"}),
        ("postgres://u:p/w@h1/db", {"host": "h1", "user": "u", "password": "p/w"}),
        ("postgres://u@h1/db", {"host": "h1", "user": "u", "password": None}),
    ],
)
def test_the_host_of_a_url_is_the_one_before_its_path(url: str, expected: dict[str, Any]) -> None:
    config = parse_db_url(url)
    assert {key: config[key] for key in expected} == expected


@pytest.mark.parametrize(
    "query", ["password=a+b", "application_name=my%20app", "options=-c%20statement_timeout%3D5s", "sslmode=require"]
)
def test_the_cli_reads_a_query_as_libpq_does(query: str) -> None:
    url = f"postgresql://u@h1:5432/db?{query}"
    direct = conninfo_to_dict(url)
    assert connection_params(parse_db_url(url)) == {**direct, "port": 5432}
    assert conninfo_to_dict(build_db_url(parse_db_url(url))) == direct


@pytest.mark.parametrize("own", ["", "&options=-c%20statement_timeout%3D5s"])
def test_the_schema_of_a_url_becomes_the_search_path(own: str) -> None:
    from stabilize.cli.config import engine_url

    options = conninfo_to_dict(engine_url(f"postgresql://u@h1/db?schema=orch{own}"))["options"]
    assert str(options).split() == [*(["-c", "statement_timeout=5s"] if own else []), "-c", "search_path=orch"]
