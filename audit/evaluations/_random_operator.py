"""What an operator does to a random workflow while it runs, for probe_random_flows.py."""

from __future__ import annotations

import collections
import random
from typing import Any

from _random_engine import go

from stabilize import Orchestrator
from stabilize.queue.messages import CancelRegion


LATE_SIGNALS = ("pause", "stop", "grow")


class Operator:
    """Pauses and resumes, cancels, signals or restarts stages of one workflow at random moments."""

    def __init__(self, mode: str, rng: random.Random, flow: str) -> None:
        self.mode, self.rng, self.flow = mode, rng, flow
        self.done: collections.Counter[str] = collections.Counter()
        self.restarted: collections.Counter[str] = collections.Counter()
        self.won_before = False
        self.signalled: set[str] = set()
        self.resumes_in: int | None = None
        self.cancels_in = rng.randint(1, 60)

    def before_a_message(self, store: Any, queue: Any) -> None:
        if self.mode == "pause":
            self._pause_or_resume(store, queue)
        elif self.mode in ("cancel", "stop", "grow"):
            self.cancels_in -= 1
            if self.cancels_in == 0:
                self._cancel(store, queue)
        if self.mode in LATE_SIGNALS and self.rng.random() < 0.03:
            self._signal(store, queue)
        if self.mode == "restart" and self.done["restarts on the way"] < 3 and self.rng.random() < 0.05:
            self._restart(store, queue)

    def is_done(self, store: Any, queue: Any) -> bool:
        """True when a workflow without a message in the queue gets none from here either."""
        if self.resumes_in is not None:
            return False
        return self.mode not in LATE_SIGNALS or not self._signal(store, queue)

    def at_the_end(self, store: Any, queue: Any) -> bool:
        """Restart a stage of a workflow that has ended. True when there is more to run."""
        return self.mode == "restart" and self.done["restarts after the end"] < 2 and self._restart(store, queue, True)

    def _cancel(self, store: Any, queue: Any) -> None:
        workflow = store.retrieve(self.flow)
        if self.mode == "cancel":
            Orchestrator(queue, store=store).cancel(workflow, "probe", "at random")
            self.done["cancellations"] += 1
        elif any(s.cancel_region and not s.status.is_complete for s in workflow.stages):
            queue.push(CancelRegion(execution_type=workflow.type.value, execution_id=self.flow, region="r"))
            self.done["canceled regions"] += 1

    def _signal(self, store: Any, queue: Any) -> bool:
        """Send the signal to each suspended stage that has not had it. True when one was sent."""
        workflow = store.retrieve(self.flow)
        waiting = [s for s in workflow.stages if s.status.name == "SUSPENDED" and s.id not in self.signalled]
        for stage in waiting:
            queue.push(go(workflow, stage))
            self.signalled.add(stage.id)
            self.done["late signals"] += 1
        return bool(waiting)

    def _pause_or_resume(self, store: Any, queue: Any) -> None:
        if self.resumes_in is None:
            workflow = store.retrieve(self.flow)
            if self.rng.random() < 0.1 and workflow.status.name == "RUNNING":
                store.pause(self.flow, "probe")
                self.done["pauses"] += 1
                self.resumes_in = self.rng.randint(0, 12)
            return
        self.resumes_in -= 1
        if self.resumes_in < 0:
            self.resumes_in = None
            Orchestrator(queue, store=store).unpause(store.retrieve(self.flow))

    def _restart(self, store: Any, queue: Any, ended: bool = False) -> bool:
        workflow = store.retrieve(self.flow)
        completed = [
            s
            for s in workflow.top_level_stages()
            if s.status.is_complete and s.status.name != "SKIPPED" and not s.milestone_ref_id
        ]
        if not completed or workflow.status.is_complete != ended:
            return False
        stage = self.rng.choice(completed)
        Orchestrator(queue, store=store).restart(workflow, stage.id)
        self.restarted[stage.ref_id] += 1
        won = stage.deferred_choice_group and stage.status.name in ("SUCCEEDED", "FAILED_CONTINUE")
        self.won_before = self.won_before or bool(won)
        self.done["restarts after the end" if ended else "restarts on the way"] += 1
        return True
