"""Process-isolated task execution.

This module provides a mechanism to execute tasks in separate processes.
This protects the main worker process from:
1. Segmentation faults (e.g., in C extensions)
2. Memory leaks or OOM kills
3. Global interpreter lock (GIL) contention
4. Stuck tasks (force kill capability)

Usage:
    executor = ProcessIsolatedTaskExecutor(timeout_seconds=14400)
    result = executor.execute(task, stage)
"""

from __future__ import annotations

import contextlib
import logging
import multiprocessing
import pickle
import traceback
from dataclasses import dataclass
from multiprocessing.connection import Connection, wait
from typing import TYPE_CHECKING, Any

from stabilize.errors import TransientError, error_text, is_transient
from stabilize.models.stage import StageExecution
from stabilize.models.status import WorkflowStatus
from stabilize.models.task import TaskExecution
from stabilize.tasks.result import TaskResult

if TYPE_CHECKING:
    from stabilize.tasks.interface import Task

logger = logging.getLogger(__name__)


IN_WORKER_PROCESS = False
TASK_FIELDS = (
    "id",
    "name",
    "implementing_class",
    "status",
    "start_time",
    "stage_start",
    "stage_end",
    "generation",
)


@dataclass
class ProcessResult:
    """Result returned from the worker process."""

    success: bool
    result: TaskResult | None = None
    error: str | None = None
    traceback: str | None = None
    exception: BaseException | None = None
    exception_type: str | None = None
    transient: bool = False


def _failure(error: Exception) -> ProcessResult:
    """The exception itself when it survives the trip between processes, otherwise its type, text and transience."""
    carried: BaseException | None = None
    with contextlib.suppress(Exception):
        copied = pickle.loads(pickle.dumps(error))  # noqa: S301
        carried = error if type(copied) is type(error) else None
    return ProcessResult(
        success=False,
        error=error_text(error),
        traceback=traceback.format_exc(),
        exception=carried,
        exception_type=type(error).__name__,
        transient=is_transient(error),
    )


def _worker_wrapper(
    task: Task,
    stage_data: dict[str, Any],
    answer: Connection,
) -> None:
    """Worker function that runs in the separate process.

    We pass raw data instead of full StageExecution object to avoid
    pickling issues with complex objects attached to stage (like execution ref).
    We reconstruct a minimal StageExecution for the task.
    """
    global IN_WORKER_PROCESS
    IN_WORKER_PROCESS = True
    try:
        stage = StageExecution(
            id=stage_data["id"],
            ref_id=stage_data["ref_id"],
            type=stage_data["type"],
            name=stage_data["name"],
            status=WorkflowStatus[stage_data["status"]],
            context=stage_data["context"],
            outputs=stage_data["outputs"],
            tasks=[TaskExecution(**fields) for fields in stage_data["tasks"]],
        )

        # Execute task
        result = task.execute(stage)

        answer.send(ProcessResult(success=True, result=result))

    except Exception as e:
        answer.send(_failure(e))
    finally:
        answer.close()


class ProcessIsolatedTaskExecutor:
    """Executes tasks in isolated processes."""

    @staticmethod
    def _on_timeout(task: Task, stage: StageExecution, seconds: float) -> TaskResult | None:
        hook = getattr(task, "on_timeout", None)
        if hook is None:
            return None
        try:
            result = hook(stage)
        except Exception as exc:
            logger.error("on_timeout raised for %s after %.1fs: %s", type(task).__name__, seconds, exc)
            return None
        return result if isinstance(result, TaskResult) else None

    def __init__(self, timeout_seconds: float = 14400.0) -> None:
        """Initialize executor with timeout.

        Args:
            timeout_seconds: Default timeout for task execution (4 hours for long-running workflows)
        """
        self.timeout_seconds = timeout_seconds

    def execute(self, task: Task, stage: StageExecution, timeout_seconds: float | None = None) -> TaskResult:
        """Execute the task in a separate process.

        A timeout, unless the task's ``on_timeout`` answers it, and a worker that ends
        without an answer are TERMINAL results.

        Args:
            task: The task instance to execute
            stage: The stage execution context
            timeout_seconds: Optional timeout override. If not provided, uses instance default.

        Returns:
            The TaskResult from the task

        Raises:
            Exception: What the task raised. One that cannot be sent between processes
                becomes a TransientError or a RuntimeError with its type and text.
        """
        # Use provided timeout or fall back to instance default
        effective_timeout = timeout_seconds if timeout_seconds is not None else self.timeout_seconds

        # Prepare stage data for pickling (avoid circular refs in full objects)
        stage_data = {
            "id": stage.id,
            "ref_id": stage.ref_id,
            "type": stage.type,
            "name": stage.name,
            "status": stage.status.name,
            "context": stage.context,
            "outputs": stage.outputs,
            "tasks": [{name: getattr(task_model, name) for name in TASK_FIELDS} for task_model in stage.tasks],
        }

        ctx = multiprocessing.get_context("spawn")
        reader, writer = ctx.Pipe(duplex=False)
        process = ctx.Process(target=_worker_wrapper, args=(task, stage_data, writer))
        process.start()
        writer.close()

        try:
            ended = wait([reader, process.sentinel], timeout=effective_timeout)
            answer = self._answer(reader)
            if ended or answer is not None:
                process.join(timeout=10)
                return self._outcome(answer) if answer else self._ended_without_an_answer(process.exitcode)

            process.terminate()
            process.join(timeout=5)
            if process.is_alive():
                process.kill()
            hooked = self._on_timeout(task, stage, effective_timeout)
            if hooked is not None:
                return hooked
            return TaskResult.terminal(error=f"Task timed out after {effective_timeout}s (Process enforced)")

        finally:
            if process.is_alive():
                with contextlib.suppress(Exception):
                    process.terminate()
            reader.close()

    @staticmethod
    def _answer(reader: Connection) -> ProcessResult | None:
        """What the worker sent, or None when it ended before it had sent a whole answer."""
        if not reader.poll(0):
            return None
        try:
            received: ProcessResult = reader.recv()
        except (EOFError, OSError):
            return None
        return received

    @staticmethod
    def _ended_without_an_answer(exitcode: int | None) -> TaskResult:
        if exitcode:
            return TaskResult.terminal(error=f"Worker process crashed with exit code {exitcode}")
        return TaskResult.terminal(error="Worker process finished but returned no result")

    @staticmethod
    def _outcome(answer: ProcessResult) -> TaskResult:
        """The worker's result; the exception its task raised is raised here."""
        if answer.success and answer.result:
            return answer.result
        logger.error("Task process failed: %s\n%s", answer.error or "Unknown error", answer.traceback)
        if answer.exception is not None:
            raise answer.exception
        text = f"{answer.exception_type or 'Exception'}: {answer.error or 'Unknown error'}"
        raise TransientError(text) if answer.transient else RuntimeError(text)
