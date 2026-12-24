import collections, itertools, random, sys, time
from types import SimpleNamespace
from stabilize import StageExecution, Workflow
from stabilize.dag.concurrency import WAITING
from stabilize.handlers.complete_workflow import CompleteWorkflowHandler
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CompleteWorkflow

seed = int(sys.argv[1]); until = time.monotonic() + 50
rng = random.Random(seed)
OPEN = ["RUNNING", "NOT_STARTED", "WAITING", "SUSPENDED", "PAUSED", "BUFFERED"]
DONE = ["SUCCEEDED", "SKIPPED", "FAILED_CONTINUE", "STOPPED", "THEN_FAIL", "CANCELED", "TERMINAL"]
GOOD = {S.SUCCEEDED, S.SKIPPED, S.FAILED_CONTINUE}

class Handler(CompleteWorkflowHandler):
    def __init__(self):
        self.handler_config = SimpleNamespace(max_stage_wait_retries=100)
        self.retry_delay = None
    def push_marked(self, *a, **k): pass

def build():
    stages = []
    for i in range(rng.choice([3, 4])):
        needs = {f"s{j}" for j in range(i) if rng.random() < 0.4}
        s = StageExecution(ref_id=f"s{i}", name=f"s{i}", type="t", requisite_stage_ref_ids=needs, context={}, tasks=[])
        if len(needs) > 1:
            s.join_type = rng.choice([JoinType.AND, JoinType.AND, JoinType.OR, JoinType.MULTI_MERGE, JoinType.DISCRIMINATOR])
        up = [o for o in stages if o.ref_id in needs]
        begun = [o for o in up if o.status in GOOD]
        able = len(begun) == len(up) if s.join_type == JoinType.AND else bool(begun)
        state = rng.choice(OPEN + DONE if able else ["NOT_STARTED", "NOT_STARTED", "CANCELED", "SKIPPED"])
        if state == "WAITING": s.context[WAITING] = 1; state = "NOT_STARTED"
        if state == "THEN_FAIL": s.context["completeOtherBranchesThenFail"] = True; state = "STOPPED"
        s.status = S[state]
        if s.join_type == JoinType.MULTI_MERGE and s.status not in (S.NOT_STARTED,):
            s.context["_mm_consumed"] = [o.ref_id for o in begun if rng.random() < 0.6] or [o.ref_id for o in begun][:1]
        stages.append(s)
    return stages

h = Handler(); seen = collections.Counter(); bad = {}
n = 0
while time.monotonic() < until:
    n += 1
    stages = build()
    wf = Workflow.create(application="x", name="x", stages=stages)
    wf.status = S.RUNNING; wf.is_canceled = True
    m = CompleteWorkflow(execution_type="PIPELINE", execution_id=wf.id)
    start = {s.ref_id: s.status for s in stages}
    still = [s for s in stages if not s.status.is_complete]
    def with_canceled(chosen):
        for s in stages: s.status = S.CANCELED if s.ref_id in chosen else start[s.ref_id]
        return h._determine_final_status(wf, m)
    final = with_canceled({s.ref_id for s in still})
    seen[str(final)] += 1
    if final is None:
        bad.setdefault("no end", (start, {s.ref_id: (sorted(s.requisite_stage_ref_ids), s.join_type.name, s.context) for s in stages})); continue
    for size in range(len(still)):
        for chosen in itertools.combinations([s.ref_id for s in still], size):
            r = with_canceled(set(chosen))
            if r is not None and r != final:
                bad.setdefault(f"{r.name} instead of {final.name}", (chosen, {k: v.name for k, v in start.items()}, {s.ref_id: (sorted(s.requisite_stage_ref_ids), s.join_type.name, s.context) for s in stages}))
                seen[f"{r.name} instead of {final.name}"] += 1
print(n, "workflows", dict(seen))
for k, v in bad.items(): print("BAD", k, v)
sys.exit(bool(bad))
