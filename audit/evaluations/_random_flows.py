"""Random workflows and what docs/guide/flow_control.rst says must become of them (#149, #150).

`spec` draws a workflow from a seed. `expected` derives the final status and the number of runs of each
stage from the guide's rules, given the choices that the delivery order decides (the winner of a deferred
choice, a gate on a milestone's RUNNING status, a cancellation of some stages). It uses no engine code.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field

DONE = {"SUCCEEDED", "FAILED_CONTINUE", "SKIPPED"}
HALTS = {"STOPPED", "CANCELED", "NOT_STARTED"}
BODIES = ["ok", "ok", "ok", "poll", "flaky", "two", "continue", "signal"]


@dataclass
class Node:
    ref: str
    needs: list[str]
    body: str = "ok"
    join: str = "AND"
    threshold: int = 0
    split: dict[str, bool] = field(default_factory=dict)
    disabled: bool = False
    mutex: str | None = None
    slot: tuple[str, int] | None = None
    group: str | None = None
    claim: str = "on_start"
    milestone: tuple[str, str] | None = None
    before: int = 0
    after: int = 0
    jump: tuple[str, int] | None = None
    region: str | None = None


@dataclass
class Fate:
    status: set[str]
    low: int
    high: int
    pruned: bool = False
    sees: frozenset[str] = frozenset()


def _ancestors(nodes: dict[str, Node], ref: str) -> set[str]:
    found: set[str] = set()
    pending = list(nodes[ref].needs)
    while pending:
        one = pending.pop()
        if one not in found:
            found.add(one)
            pending += nodes[one].needs
    return found


def spec(seed: int, loops: bool = False, stops: bool = False) -> dict[str, Node]:
    rng = random.Random(seed)
    nodes: dict[str, Node] = {}
    refs = [f"s{i}" for i in range(rng.randint(3, 9))]
    for i, ref in enumerate(refs):
        count = 0 if i == 0 or rng.random() < 0.15 else rng.randint(1, min(3, i))
        node = Node(ref, sorted(rng.sample(refs[:i], count)), body=rng.choice(BODIES))
        if len(node.needs) > 1:
            node.join = rng.choice(["AND", "AND", "OR", "MULTI_MERGE", "DISCRIMINATOR", "N_OF_M"])
            if node.join == "MULTI_MERGE" and node.body == "signal":
                node.body = "poll"
            if node.join == "N_OF_M":
                node.threshold = rng.randint(1, len(node.needs))
        node.disabled = rng.random() < 0.1
        if rng.random() < 0.15:
            node.mutex = "m"
        elif rng.random() < 0.15:
            node.slot = ("k", 1 + seed % 2)
        if rng.random() < 0.2:
            node.before, node.after = rng.randint(0, 2), rng.randint(0, 2)
        nodes[ref] = node
    for ref in refs:
        after = [n.ref for n in nodes.values() if ref in n.needs]
        if after and not nodes[ref].disabled and rng.random() < 0.35:
            nodes[ref].split = {s: rng.random() < 0.6 for s in after if rng.random() < 0.8}
    if loops:
        _add_loop(rng, nodes)
        return nodes
    _add_choice(rng, nodes)
    open_to_a_gate = [n.ref for n in nodes.values() if not n.group and n.join != "MULTI_MERGE"]
    if rng.random() < 0.3 and open_to_a_gate:
        gated = rng.choice(open_to_a_gate)
        others = [r for r in refs if r != gated and gated not in _ancestors(nodes, r)]
        if others:
            nodes[gated].milestone = (rng.choice(others), rng.choice(["SUCCEEDED", "RUNNING"]))
    if rng.random() < 0.15:
        nodes[rng.choice(refs)].body = "fail"
    if stops:
        _add_stops(rng, nodes)
    return nodes


def _add_stops(rng: random.Random, nodes: dict[str, Node]) -> None:
    """Let one or two stages stop their own branch, or put them into the region the operator cancels."""
    for node in nodes.values():
        if node.body == "fail":
            node.body = "ok" if node.group else "stop"
    for node in rng.sample(list(nodes.values()), rng.randint(1, 2)):
        if node.group or node.disabled or rng.random() < 0.4:
            node.region = "r"
        else:
            node.body = "stop"


def _add_choice(rng: random.Random, nodes: dict[str, Node]) -> None:
    if rng.random() > 0.3:
        return
    first = rng.choice(list(nodes.values()))
    led_from = {n.ref for n in nodes.values() if n.disabled and any(n.ref in m.needs for m in nodes.values())}
    members = [n for n in nodes.values() if n.needs == first.needs and n.ref not in led_from][:3]
    if len(members) < 2:
        return
    claim = rng.choice(["on_start", "on_complete"])
    for member in members:
        member.group, member.claim = "g", claim
        member.join, member.threshold, member.before, member.after = "AND", 0, 0, 0


def _add_loop(rng: random.Random, nodes: dict[str, Node]) -> None:
    pairs = [(n.ref, a) for n in nodes.values() for a in sorted(_ancestors(nodes, n.ref) | {n.ref})]
    rng.shuffle(pairs)
    for source, target in pairs:
        fates = expected(nodes, {})
        ends = nodes[source], nodes[target]
        dead = [n for n in ends if fates[n.ref].pruned or "TERMINAL" in fates[n.ref].status]
        if dead or any(n.disabled or n.join == "MULTI_MERGE" for n in ends):
            continue
        nodes[source].jump, nodes[source].body = (target, rng.randint(1, 3)), "ok"
        for node in nodes.values():
            if node.body == "signal":
                node.body = "poll"
        return


def _region(nodes: dict[str, Node]) -> tuple[set[str], set[str], int]:
    """The stages between the target and the source of the loop, those behind the target, and the jumps."""
    for node in nodes.values():
        if node.jump:
            target, times = node.jump
            behind = {r for r in nodes if target in _ancestors(nodes, r)} | {target}
            return behind & (_ancestors(nodes, node.ref) | {node.ref}), behind, times
    return set(), set(), 0


def expected(nodes: dict[str, Node], seen: dict[str, str]) -> dict[str, Fate]:
    """What each stage must come to; *seen* holds the observed statuses that decide an open choice."""
    fates: dict[str, Fate] = {}
    region, behind, times = _region(nodes)
    loose = any(nodes[r].join not in ("AND", "OR") for r in region)
    before = {a for r in behind for a in _ancestors(nodes, r)} - behind if loose else set()
    pending = list(nodes)
    while pending:
        ref = next(r for r in pending if _known(nodes, nodes[r], fates))
        pending.remove(ref)
        fate = _fate(nodes, nodes[ref], fates, seen)
        if fate.high:
            if ref in region and not loose:
                fate.low, fate.high = fate.low * (times + 1), fate.high * (times + 1)
            elif ref in behind:
                fate.high *= times + 1
                if loose:
                    fate.high += times
                    fate.sees -= before
        fates[ref] = fate
    return fates


def _known(nodes: dict[str, Node], node: Node, fates: dict[str, Fate]) -> bool:
    needed = set(node.needs) | ({node.milestone[0]} if node.milestone else set())
    return needed <= set(fates)


def carries(nodes: dict[str, Node], fates: dict[str, Fate], upstream: str, ref: str) -> bool:
    """Whether *ref* waits for *upstream*. The split of a stage that is skipped or halts is not evaluated."""
    undecided = fates[upstream].status == {"SKIPPED"} or fates[upstream].status & HALTS
    return not fates[upstream].pruned and bool(undecided or nodes[upstream].split.get(ref, True))


def _waits_for_good(node: Node, live: int, blocked: int) -> bool:
    """Whether a join cannot be met because *blocked* of its *live* upstreams halted or wait behind one that did."""
    if node.join in ("AND", "OR"):
        return blocked > 0
    return live - blocked < (node.threshold if node.join == "N_OF_M" else 1)


def _fate(nodes: dict[str, Node], node: Node, fates: dict[str, Fate], seen: dict[str, str]) -> Fate:
    live = [u for u in node.needs if carries(nodes, fates, u, node.ref)]
    blocked = sum(bool(fates[u].status & HALTS) for u in live)
    if node.region and seen.get(node.ref) == "CANCELED":
        return Fate({"CANCELED"}, 0, max(1, len(live)))
    if node.needs and not live:
        return Fate({"SKIPPED"}, 0, 0, pruned=True)
    full = node.join in ("AND", "OR")
    sees: frozenset[str] = frozenset()
    if full:
        for u in live:
            sees |= fates[u].sees | ({u} if fates[u].low else set())
    if blocked and _waits_for_good(node, len(live), blocked) and seen.get(node.ref) != "TERMINAL":
        return Fate({"NOT_STARTED"}, 0, 0, sees=sees)
    if node.join == "N_OF_M" and node.threshold > len(live):
        return Fate({"TERMINAL"}, 0, 0, sees=sees)
    if node.disabled:
        return Fate({"SKIPPED"}, 0, 0, sees=sees)
    if node.milestone:
        ref, status = node.milestone
        reachable = "SUCCEEDED" in fates[ref].status if status == "SUCCEEDED" else fates[ref].high > 0
        if not reachable or (status == "RUNNING" and seen.get(node.ref) == "SKIPPED"):
            return Fate({"SKIPPED"}, 0, 0, sees=sees)
    if node.group and seen.get(node.ref) == "SKIPPED":
        return Fate({"SKIPPED"}, 0, 1 if node.claim == "on_complete" else 0, pruned=True)
    runs = len(live) - blocked if node.join == "MULTI_MERGE" and node.body != "stop" else 1
    status = {"continue": "FAILED_CONTINUE", "fail": "TERMINAL", "stop": "STOPPED"}.get(node.body, "SUCCEEDED")
    return Fate({status}, runs, runs, sees=sees)


def halted(nodes: dict[str, Node], fates: dict[str, Fate]) -> set[str]:
    """The stages that must not run because a stage they wait for ends TERMINAL."""
    ends = {r for r, f in fates.items() if "TERMINAL" in f.status}
    stuck: set[str] = set()
    grew = True
    while grew:
        grew = False
        for node in nodes.values():
            live = [u for u in node.needs if carries(nodes, fates, u, node.ref)]
            blocked = [u for u in live if u in ends or u in stuck]
            if node.ref not in stuck and blocked and (node.join in ("AND", "OR") or len(blocked) == len(live)):
                stuck.add(node.ref)
                grew = True
    return stuck
