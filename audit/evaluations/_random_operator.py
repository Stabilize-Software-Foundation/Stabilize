"""What an operator does to a random workflow while it runs, for probe_random_flows.py."""

from __future__ import annotations

import collections
import random
from typing import Any

from stabilize import Orchestrator



class Operator:
    """Pauses and resumes, cancels, or restarts stages of one workflow at random moments."""

    def __init__(self, mode: str, rng: random.Random, flow: str) -> None:
        self.mode, self.rng, self.flow = mode, rng, flow
        self.done: collections.Counter[str] = collections.Counter()
        self.restarted: collections.Counter[str] = collections.Counter()
        self.resumes_in: int | None = None
        self.cancels_in = rng.randint(1, 60)

    def before_a_message(self, store: Any, queue: Any) -> None:
        if self.mode == "pause":
            self._pause_or_resume(store, queue)
        elif self.mode == "cancel":
            self.cancels_in -= 1
            if self.cancels_in == 0:
                Orchestrator(queue, store=store).cancel(store.retrieve(self.flow), "probe", "at random")
                self.done["cancellations"] += 1
        elif self.mode == "restart" and self.done["restarts on the way"] < 3 and self.rng.random() < 0.05:
            self._restart(store, queue)

    def at_the_end(self, store: Any, queue: Any) -> bool:
        """Restart a stage of a workflow that has ended. True when there is more to run."""
        return self.mode == "restart" and self.done["restarts after the end"] < 2 and self._restart(store, queue, True)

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
        self.done["restarts after the end" if ended else "restarts on the way"] += 1
        return True
