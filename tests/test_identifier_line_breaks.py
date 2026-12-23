from __future__ import annotations

from typing import Any

import pytest

from stabilize.cli import config, queue_table_cli
from stabilize.persistence import pool_options, tenancy, worker_tag
from stabilize.tasks import python as python_task
from stabilize.tasks import ssh as ssh_task

CHECKS: dict[str, tuple[Any, str]] = {
    "tenant": (tenancy.validate_tenant, "acme"),
    "engine-schema": (pool_options.validate_schema_name, "orchestration"),
    "cli-schema": (config.validate_schema_name, "orchestration"),
}
PATTERNS: dict[str, tuple[Any, str]] = {
    "worker": (worker_tag.WORKER_ID_RE, "w-1"),
    "queue-table": (queue_table_cli.NAME_RE, "queue_messages"),
    "ssh-host": (ssh_task._VALID_HOST_RE, "host-1"),
    "ssh-user": (ssh_task._VALID_USER_RE, "deploy"),
    "python-module": (python_task._VALID_IDENTIFIER_RE, "pkg.mod"),
}


@pytest.mark.parametrize("kind", sorted(CHECKS))
def test_a_name_that_ends_in_a_line_break_is_refused(kind: str) -> None:
    check, name = CHECKS[kind]
    assert check(name) == name
    with pytest.raises((ValueError, SystemExit)):
        check(name + "\n")


@pytest.mark.parametrize("kind", sorted(PATTERNS))
def test_a_pattern_does_not_accept_a_final_line_break(kind: str) -> None:
    pattern, name = PATTERNS[kind]
    assert pattern.match(name)
    assert not pattern.match(name + "\n"), f"{kind} accepts a name with a line break at its end"
