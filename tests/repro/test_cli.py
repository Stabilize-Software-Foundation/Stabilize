from __future__ import annotations

import subprocess
import sys
from typing import Any

import pytest


def _cli(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, "-m", "stabilize.cli.main", *args], capture_output=True, text=True, timeout=120)


COMMANDS = {
    "purge-workflows": ["--completed-before-days", "1", "--dry-run"],
    "prune-processed": [],
    "prune-signals": ["--dry-run"],
    "purge-events": ["--older-than-days", "1", "--dry-run"],
}


@pytest.mark.parametrize("how", ["public", "url", "environment"])
@pytest.mark.parametrize("command", sorted(COMMANDS))
def test_c72_a_maintenance_command_reaches_the_engine_schema(postgres_url: str, monkeypatch: Any, how: str, command: str) -> None:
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
    done = _cli(command, "--db-url", url, *COMMANDS[command])
    assert done.returncode == 0, (done.stdout[-300:] + done.stderr[-300:]).replace("\n", " | ")


def test_c73_an_at_sign_in_a_query_parameter_does_not_change_the_host() -> None:
    from stabilize.cli.config import parse_db_url

    assert parse_db_url("postgres://h1/db?application_name=a@h2/x")["host"] == "h1"
    assert parse_db_url("postgres://u:p@h1:5432/db?application_name=a@h2/x")["host"] == "h1"
