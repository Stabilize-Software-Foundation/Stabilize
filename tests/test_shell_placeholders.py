from __future__ import annotations

import logging
import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any, NamedTuple

import pytest

from stabilize.models.status import WorkflowStatus as S
from stabilize.tasks.shell import ShellTask
from tests.flow_engine import stage

VALUES = [
    "", "plain", "two words", " lead", "\ttab", "it's", "'", '"', "\\", "$", "a\\b", "ends\\\\", 'say "hi"', "é", "*",
    "~", "#x", "!x", "}", "{v}", "$HOME", "$'x'", "$(touch MARK)", "`touch MARK`", "; touch MARK;", "&& touch MARK",
    "'; touch MARK; '", '"; touch MARK; "', '"$(touch MARK)"', "line1\nline2", "EOF", "a\nEOF\ntouch MARK",
]  # fmt: skip


class Place(NamedTuple):
    command: str
    expected: Callable[[str], str]
    may_refuse: Callable[[str], bool] = lambda value: False
    shells: tuple[str, ...] = ("sh", "bash")


def bracketed(value: str) -> str:
    return f"[{value}]"


def ends_heredoc(value: str) -> bool:
    return "EOF" in value.split("\n")


def is_special(value: str) -> bool:
    return value != "plain"


PLACES = {
    "unquoted": Place("printf '[%s]' {v}", bracketed),
    "single_quotes": Place("printf '[%s]' 'a {v} b'", lambda v: f"[a {v} b]"),
    "double_quotes": Place("printf '[%s]' \"a {v} b\"", lambda v: f"[a {v} b]"),
    "joined_quotes": Place("printf '[%s]' x{v}'{v}'\"{v}\"", lambda v: f"[x{v}{v}{v}]"),
    "escaped_quotes": Place('printf \'[%s]\' "\\"{v}\\""', lambda v: f'["{v}"]'),
    "backslash_in_double_quotes": Place("printf '[%s]' \"\\{v}\"", lambda v: f"[\\{v}]"),
    "substitution": Place("printf '[%s]' \"$(printf '%s' {v})\"", bracketed),
    "quoted_in_substitution": Place('printf \'[%s]\' "$(printf \'%s\' "{v}")"', bracketed),
    "subshell": Place("(printf '[%s]' \"{v}\")", bracketed),
    "braces": Place("{ printf '[%s]' {v}; }", bracketed),
    "after_a_comment": Place("# it's {v}\nprintf '[%s]' {v}", bracketed),
    "after_a_heredoc": Place("cat <<EOF >/dev/null\nit's\nEOF\nprintf '[%s]' {v}", bracketed),
    "heredoc": Place("cat <<EOF\n[{v}]\nEOF", bracketed, ends_heredoc),
    "quoted_heredoc": Place("cat <<'EOF'\n[{v}]\nEOF", bracketed, ends_heredoc),
    "substitution_in_heredoc": Place("cat <<EOF\n[$(printf '%s' {v})]\nEOF", bracketed, ends_heredoc),
    "backquotes": Place("x=`printf '%s' {v}`; printf '[%s]' \"$x\"", bracketed),
    "backquotes_in_double_quotes": Place("printf '[%s]' \"`printf '%s' {v}`\"", bracketed),
    "case_in_substitution": Place(
        "printf '[%s]' \"$(case a in a) printf '%s' {v};; esac)\"", bracketed, is_special
    ),
    "parameter_default": Place("printf '[%s]' \"${UNSET_NAME:-{v}}\"", bracketed, is_special),
    "ansi_quotes": Place("printf '[%s]' $'a\\t{v}'", lambda v: f"[a\t{v}]", shells=("bash",)),
}  # fmt: skip

CASES = [pytest.param(name, shell, id=f"{name}-{shell}") for name in PLACES for shell in PLACES[name].shells]


def run(command: str, shell: str, cwd: Path, **values: Any) -> tuple[Any, str]:
    executable = shutil.which(shell)
    if executable is None:
        pytest.skip(f"no {shell} here")
    context = {"command": command, "shell": executable, "cwd": str(cwd), **values}
    result = ShellTask().execute(stage("s", "x", context=context))
    return result, str((result.context.get("error") or result.context) if result.status == S.TERMINAL else "")


@pytest.mark.parametrize(("name", "shell"), CASES)
def test_a_value_arrives_as_text_or_the_command_is_not_run(tmp_path: Path, name: str, shell: str) -> None:
    place = PLACES[name]
    wrong = []
    filled = 0
    for value in VALUES:
        result, error = run(place.command, shell, tmp_path, v=value)
        if (tmp_path / "MARK").exists():
            (tmp_path / "MARK").unlink()
            wrong.append(f"{value!r} ran as a command")
        if result.status == S.TERMINAL and "was not run" in error and place.may_refuse(value):
            continue
        filled += 1
        got = (result.outputs or {}).get("stdout")
        if got != place.expected(value):
            wrong.append(f"{value!r} arrived as {got!r} {error}")
    assert not wrong, "\n".join(wrong)
    assert filled, "every value was refused"


@pytest.mark.parametrize(
    ("command", "expected"),
    [
        pytest.param("v=shell; printf '[%s]' ${v}", "[shell]", id="shell_variable"),
        pytest.param("printf '[%s]' \\{v}", "[{v}]", id="escaped_brace"),
        pytest.param("printf '[%s]' {other}", "[{other}]", id="unknown_name"),
    ],
)
def test_text_that_is_not_a_placeholder_is_left_alone(tmp_path: Path, command: str, expected: str) -> None:
    result, error = run(command, "sh", tmp_path, v="context")
    assert (result.outputs or {}).get("stdout") == expected, error


@pytest.mark.parametrize(("value", "expected"), [("41", "[42]"), ("x[$(touch MARK)]", None), ("1; 2", None)])
def test_shell_arithmetic_takes_a_number_only(tmp_path: Path, value: str, expected: str | None) -> None:
    result, error = run("printf '[%s]' $(( {v} + 1 ))", "bash", tmp_path, v=value)
    assert not (tmp_path / "MARK").exists(), "the value ran as a command"
    assert (result.outputs or {}).get("stdout") == expected, error
    assert ("was not run" in error) == (expected is None), error


def test_a_masked_value_is_not_logged_in_its_quoted_form(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    secret = "pa\"ss'wo$rd"
    with caplog.at_level(logging.DEBUG, logger="stabilize.tasks.shell"):
        result, error = run('printf "%s" "{token}"', "sh", tmp_path, token=secret, secrets=["token"])
    assert result.status == S.SUCCEEDED, error
    logged = [r.getMessage() for r in caplog.records if "executing" in r.getMessage()]
    assert logged and "***" in logged[0], logged
    assert "ss" not in logged[0] and "wo" not in logged[0], logged
