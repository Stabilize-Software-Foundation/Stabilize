from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from manual_ids import HEADER, test_ids  # noqa: E402

REPO = Path(__file__).resolve().parents[2]
MANUAL = REPO / "audit" / "redproof" / "manual"
PYTHON = os.environ.get("MANUAL_PROOFS_PYTHON", sys.executable)
EXPORT = ["src", "tests", "migrations", "pyproject.toml"]
ABNORMAL_TAIL = 30


def tail(rc: int, out: str) -> str:
    lines = out.strip().splitlines()
    if rc in (0, 1):
        return str([line for line in lines if line.startswith(("FAILED ", "ERROR "))] or lines[-1:])
    return f"last {ABNORMAL_TAIL} lines of output:\n" + "\n".join(lines[-ABNORMAL_TAIL:])


def named(diff: Path) -> str:
    ids = test_ids(diff)
    more = f" and {len(ids) - 1} more" if len(ids) > 1 else ""
    return ids[0] + more if ids else diff.name


def shard_of(diffs: list[Path], spec: str) -> list[Path]:
    if not spec:
        return diffs
    index, count = (int(part) for part in spec.split("/"))
    if not 1 <= index <= count:
        raise SystemExit(f"MANUAL_PROOFS_SHARD={spec!r} is not INDEX/COUNT with 1 <= INDEX <= COUNT")
    return [diff for position, diff in enumerate(diffs) if position % count == index - 1]


def export(dest: Path) -> None:
    if (REPO / ".git").exists():
        archive = subprocess.run(["git", "-C", str(REPO), "archive", "HEAD", *EXPORT], check=True, capture_output=True)
        subprocess.run(["tar", "-x", "-C", str(dest)], input=archive.stdout, check=True)
        return
    skip = shutil.ignore_patterns("__pycache__", "*.pyc")
    for name in EXPORT:
        source = REPO / name
        if source.is_dir():
            shutil.copytree(source, dest / name, ignore=skip)
        else:
            shutil.copy2(source, dest / name)


def env_for(tree: Path) -> dict[str, str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(tree / "src")
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["COLUMNS"] = "600"
    env.pop("VIRTUAL_ENV", None)
    return env


def imports_tree(tree: Path) -> bool:
    out = subprocess.run(
        [PYTHON, "-c", "import stabilize; print(stabilize.__file__)"],
        cwd=tree,
        env=env_for(tree),
        capture_output=True,
        text=True,
    )
    return out.stdout.strip().startswith(str(tree / "src") + "/")


def run_tests(tree: Path, ids: list[str]) -> tuple[int, str]:
    proc = subprocess.run(
        [PYTHON, "-m", "pytest", *ids, "-q", "-p", "no:cacheprovider", "-p", "no:logging", "-rf"],
        cwd=tree,
        env=env_for(tree),
        capture_output=True,
        text=True,
        timeout=900,
    )
    return proc.returncode, proc.stdout + proc.stderr


def survivors(ids: list[str], out: str) -> list[str]:
    """The tests without a FAILED line of their own; one case is enough for a test named without its parameters."""
    failed = [f"{line} - " for line in out.splitlines() if line.startswith("FAILED ")]
    marks = {test_id: (" - ",) if test_id.endswith("]") else (" - ", "[") for test_id in ids}
    return [
        test_id
        for test_id in ids
        if not any(line.startswith(f"FAILED {test_id}{mark}") for line in failed for mark in marks[test_id])
    ]


def prove(diff: Path) -> tuple[bool, str]:
    ids = test_ids(diff)
    if not ids:
        return False, "diff has no test-id header"
    work = Path(tempfile.mkdtemp(prefix="manual-proof-"))
    try:
        clean = work / "clean"
        mutant = work / "mutant"
        for tree in (clean, mutant):
            tree.mkdir()
            export(tree)
            if not imports_tree(tree):
                return False, f"stabilize is not imported from {tree / 'src'}"
        rc, out = run_tests(clean, ids)
        if rc != 0:
            return False, f"not green on the unmutated tree (pytest exit {rc}): {tail(rc, out)}"
        applied = subprocess.run(["git", "apply", "-p1", str(diff)], cwd=mutant, capture_output=True, text=True)
        if applied.returncode != 0:
            return False, f"patch failed: {applied.stdout.strip()} {applied.stderr.strip()}"
        rc, out = run_tests(mutant, ids)
        alive = survivors(ids, out)
        if rc != 1 or alive:
            return False, f"mutant did not fail {alive} in the call phase (pytest exit {rc}): {tail(rc, out)}"
        return True, next(line for line in out.splitlines() if line.startswith("FAILED "))
    finally:
        shutil.rmtree(work, ignore_errors=True)


def repeat(diff: Path, times: int) -> tuple[bool, str]:
    """Run the diff's tests *times* on the unmutated tree and *times* on its mutant; every run must agree."""
    ids = test_ids(diff)
    work = Path(tempfile.mkdtemp(prefix="manual-proof-repeat-"))
    try:
        clean = work / "clean"
        mutant = work / "mutant"
        for tree in (clean, mutant):
            tree.mkdir()
            export(tree)
        applied = subprocess.run(["git", "apply", "-p1", str(diff)], cwd=mutant, capture_output=True, text=True)
        if applied.returncode != 0:
            return False, f"patch failed: {applied.stdout.strip()} {applied.stderr.strip()}"
        for run in range(1, times + 1):
            rc, out = run_tests(clean, ids)
            if rc != 0:
                return False, f"clean run {run} of {times} exited {rc}: {tail(rc, out)}"
            rc, out = run_tests(mutant, ids)
            if rc != 1 or survivors(ids, out):
                return False, f"mutant run {run} of {times} exited {rc}: {tail(rc, out)}"
        return True, f"{times} clean runs exited 0 and {times} mutant runs exited 1"
    finally:
        shutil.rmtree(work, ignore_errors=True)


def repeat_only(only: str, times: int) -> int:
    chosen = [diff for diff in sorted(MANUAL.glob("*.diff")) if any(only in test_id for test_id in test_ids(diff))]
    if not chosen:
        print(f"[FAIL] no stored diff names a test containing {only!r}; an empty check proves nothing")
        return 1
    bad = 0
    for diff in chosen:
        ok, detail = repeat(diff, times)
        print(f"[{'PASS' if ok else 'FAIL'}] {named(diff)} {detail}", flush=True)
        bad += 0 if ok else 1
    return 1 if bad else 0


def self_test() -> int:
    script = "import os, sys\nfor n in range(40):\n    print('line', n)\nsys.stdout.flush()\nos.abort()\n"
    proc = subprocess.run([PYTHON, "-c", script], capture_output=True, text=True)
    told = tail(proc.returncode, proc.stdout + proc.stderr).splitlines()
    expected = [f"line {n}" for n in range(40 - ABNORMAL_TAIL, 40)]
    one = tail(1, proc.stdout)
    pair = [f"{HEADER}a.py::t[x]", f"{HEADER}a.py::t[x-y]", "--- a/src/m.py", f"{HEADER}not in the header"]
    with tempfile.TemporaryDirectory() as folder:
        stored = Path(folder, "pair.diff")
        stored.write_text("\n".join(pair))
        ids = test_ids(stored)
    alive = survivors(ids, "FAILED a.py::t[x-y] - AssertionError: a - b\nERROR a.py::t[x] - fixture")
    bare = survivors(["a.py::t", "a.py::u"], "FAILED a.py::t[x] - AssertionError\nFAILED a.py::uv - AssertionError")
    checks = [
        (proc.returncode == -6, f"a run that called os.abort() exited {proc.returncode}"),
        (told[1:] == expected, f"its report keeps {len(told) - 1} lines, from {told[1:2]} to {told[-1:]}"),
        (one == "['line 39']", f"a run that exited 1 is reported by its last line: {one}"),
        (ids == ["a.py::t[x]", "a.py::t[x-y]"], f"a diff may name two tests: {ids}"),
        (alive == ["a.py::t[x]"], f"a test without a FAILED line of its own survives: {alive}"),
        (bare == ["a.py::u"], f"one failed case is enough for a test named without parameters: {bare}"),
    ]
    for ok, detail in checks:
        print(f"[{'PASS' if ok else 'FAIL'}] {detail}", flush=True)
    return 0 if all(ok for ok, _ in checks) else 1


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--only", help="with --repeat: the stored diffs whose test id contains this text")
    parser.add_argument("--repeat", type=int, default=0, help="run each chosen proof this many times")
    parser.add_argument("--self-test", action="store_true", help="check what is reported for a run that aborted")
    args = parser.parse_args()
    if args.self_test:
        return self_test()
    if args.repeat > 0:
        return repeat_only(args.only or "", args.repeat)
    every = sorted(MANUAL.glob("*.diff"))
    spec = os.environ.get("MANUAL_PROOFS_SHARD", "")
    diffs = shard_of(every, spec)
    if not diffs:
        print("[FAIL] no manual proofs found; an empty check proves nothing")
        return 1
    print(f"{len(diffs)} of {len(every)} stored diffs in this run (MANUAL_PROOFS_SHARD={spec or 'unset'})", flush=True)
    bad = 0
    for diff in diffs:
        ok, detail = prove(diff)
        print(f"[{'PASS' if ok else 'FAIL'}] {named(diff)} {detail}", flush=True)
        if not ok:
            bad += 1
    print(f"manual proofs: {len(diffs) - bad} of {len(diffs)} red on their mutant and green without it")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
