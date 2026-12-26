"""Turns a world into the messy stream a real payer sees, and writes down the truth.

`Script.events` is what gets published. Everything else on the script is the answer sheet: what
each claim must look like at the end, which events must be refused and why, and which planted
frauds must be found. It is worked out here with plain dictionaries, on purpose without Spark,
so the pipeline is checked against something that cannot share its bugs.
"""

from __future__ import annotations

import datetime as dt
import json
import math
import random
import statistics
from collections import Counter, defaultdict
from dataclasses import dataclass, field, replace
from decimal import Decimal

from ..answers import natural_problems
from .world import DAY, Claim, MemberRecord, World


@dataclass(frozen=True)
class Damage:
    """Shares are of the number of claims, except `fraud_cases`, which is a count per rule."""

    repeated: float = 0.03
    corrected: float = 0.06
    cancelled: float = 0.02
    overtaken: float = 0.01
    broken: float = 0.01
    conflicting: float = 0.002
    fraud_cases: int = 12

    @classmethod
    def none(cls) -> Damage:
        return cls(0, 0, 0, 0, 0, 0, 0)


@dataclass
class Script:
    events: list[tuple[str, str]] = field(default_factory=list)  # (key, JSON) in publishing order
    member_events: list[tuple[str, str]] = field(default_factory=list)
    current: dict[str, dict] = field(default_factory=dict)  # claim → its final version
    versions: set[tuple[str, int]] = field(default_factory=set)
    refused: Counter = field(default_factory=Counter)  # broken rule → count
    repeats: int = 0
    conflicts: int = 0
    planted: list[tuple[str, frozenset[str]]] = field(default_factory=list)  # (rule, claims)
    withdrawn: list[tuple[str, frozenset[str]]] = field(default_factory=list)  # planted, then cancelled


@dataclass
class _Event:
    at: dt.datetime
    order: float
    body: dict | None
    text: str
    broken_rule: str | None = None
    kind: str = "normal"


def _body(claim: Claim, version: int, kind: str, at: dt.datetime, suffix: str = "") -> dict:
    return {
        "event_id": f"{claim.claim_id}-v{version}{suffix}",
        "event_type": kind,
        "claim_id": claim.claim_id,
        "claim_version": version,
        "event_time": at.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "claim": {
            "claim_type": claim.claim_type,
            "member_id": claim.member_id,
            "provider_id": claim.provider_id,
            "service_from": claim.service_from.isoformat() if claim.service_from else None,
            "service_to": claim.service_to.isoformat() if claim.service_to else None,
            "service_group": claim.service_group,
            "paid_amount": float(claim.paid_amount),
            "diagnosis_codes": list(claim.diagnosis_codes),
            "procedure_codes": list(claim.procedure_codes),
        },
    }


def _member_body(m: MemberRecord, n: int) -> dict:
    return {
        "event_id": f"{m.member_id}-{n}",
        "member_id": m.member_id,
        "effective_from": m.effective_from.isoformat(),
        "recorded_at": m.recorded_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "member": {
            "birth_date": m.birth_date.isoformat(),
            "death_date": m.death_date.isoformat() if m.death_date else None,
            "sex": m.sex,
            "state_code": m.state_code,
            "county_code": m.county_code,
            "part_a_months": m.part_a_months,
            "part_b_months": m.part_b_months,
        },
    }


# How an event can be broken, and the rule that must catch it.
_BREAKERS = [
    ("payload.unreadable", None),
    ("paid_amount.min", lambda b: b["claim"].update(paid_amount=-50.0)),
    ("paid_amount.type", lambda b: b["claim"].update(paid_amount="12O.50")),
    ("member_id.required", lambda b: b["claim"].update(member_id="  ")),
    ("claim_type.one_of", lambda b: b["claim"].update(claim_type="DENTAL")),
    ("service_from.type", lambda b: b["claim"].update(service_from="31/02/2009")),
    ("service_dates_in_order", lambda b: b["claim"].update(service_to="2001-01-01")),
    ("claim_version.required", lambda b: b.pop("claim_version")),
]


def damage(world: World, how: Damage | None = None, seed: int = 11) -> Script:
    how = how or Damage()
    rng = random.Random(seed)
    script = Script()
    events: list[_Event] = []
    members = list(world.members)

    def recorded(claim: Claim) -> dt.datetime:
        day = claim.service_to or claim.service_from or dt.date(2010, 1, 1)
        return dt.datetime.combine(day + rng.randrange(1, 20) * DAY, dt.time(8)) + dt.timedelta(
            seconds=rng.randrange(36_000)
        )

    def send(body: dict, at: dt.datetime, kind: str = "normal") -> _Event:
        event = _Event(at, rng.random(), body, json.dumps(body), kind=kind)
        events.append(event)
        return event

    def later(at: dt.datetime, low: int, high: int) -> dt.datetime:
        return at + rng.randrange(low, high) * DAY

    # Claims that are left alone can safely be used to plant fraud next to.
    pool = [c for c in world.claims if c.service_from and c.service_to]
    rng.shuffle(pool)
    count = len(world.claims)

    def take(share: float) -> list[Claim]:
        n = round(share * count)
        taken, pool[:] = pool[:n], pool[n:]
        return taken

    corrected, cancelled, overtaken = take(how.corrected), take(how.cancelled), take(how.overtaken)
    repeated, conflicting = take(how.repeated), take(how.conflicting)
    special = {
        c.claim_id for group in (corrected, cancelled, overtaken, repeated, conflicting) for c in group
    }
    has_stay = {c.member_id for c in world.claims if c.claim_type == "INPATIENT"}

    for claim in world.claims:
        if claim.claim_id not in special:
            at = recorded(claim)
            send(_body(claim, 1, "SUBMIT", at), at)

    def fix(claim: Claim) -> Claim:
        """A believable correction: another amount, provider or month."""
        roll = rng.random()
        if roll < 0.2:
            return replace(claim, provider_id=rng.choice(world.claims).provider_id)
        if roll < 0.35 and claim.member_id not in has_stay:
            shift = -rng.randrange(20, 40) * DAY
            if claim.service_from + shift >= dt.date(2008, 1, 1):
                return replace(
                    claim, service_from=claim.service_from + shift, service_to=claim.service_to + shift
                )
        return replace(
            claim, paid_amount=(claim.paid_amount * Decimal(rng.uniform(0.8, 1.2))).quantize(Decimal("0.01"))
        )

    for claim in corrected:
        at, latest = recorded(claim), claim
        send(_body(claim, 1, "SUBMIT", at), at)
        for version in range(2, 3 + (rng.random() < 0.25)):
            at, latest = later(at, 5, 60), fix(latest)
            send(_body(latest, version, "ADJUST", at), at)
    for claim in cancelled:
        at = recorded(claim)
        send(_body(claim, 1, "SUBMIT", at), at)
        at = later(at, 2, 45)
        send(_body(claim, 2, "VOID", at), at)
    for claim in overtaken:
        # The correction leaves another system first and is published before the claim it corrects.
        at = recorded(claim)
        send(_body(fix(claim), 2, "ADJUST", later(at, 1, 10)), at)
        send(_body(claim, 1, "SUBMIT", at), later(at, 1, 10))
    for claim in repeated:
        at = recorded(claim)
        body = _body(claim, 1, "SUBMIT", at)
        for _ in range(rng.choice([2, 2, 3])):
            send(body, at)
            at = later(at, 0, 30)
    for claim in conflicting:
        at = recorded(claim)
        send(_body(claim, 1, "SUBMIT", at), at)
        rival = replace(claim, paid_amount=claim.paid_amount + 111)
        send(_body(rival, 1, "SUBMIT", at, suffix="-other"), later(at, 1, 5), kind="conflict")

    sound = [c for c in world.claims if not natural_problems(_body(c, 1, "SUBMIT", dt.datetime(2011, 1, 1)))]
    for i in range(round(how.broken * count)):
        source = rng.choice(sound)
        rule, breaker = _BREAKERS[i % len(_BREAKERS)]
        broken = replace(source, claim_id=f"BAD{i:06d}")
        at = recorded(source)
        body = _body(broken, 1, "SUBMIT", at)
        if breaker:
            breaker(body)
            text = json.dumps(body)
        else:
            text = json.dumps(body)[: rng.randrange(20, 90)]
        events.append(_Event(at, rng.random(), None, text, broken_rule=rule))

    _plant_fraud(world, pool, members, how.fraud_cases, rng, script, send, recorded, later)

    events.sort(key=lambda e: (e.at, e.order))
    _write_answers(events, script)
    script.events = [(e.body["claim_id"] if e.body else "?", e.text) for e in events]
    numbered: Counter = Counter()
    members.sort(key=lambda m: (m.recorded_at, m.member_id))
    for m in members:
        numbered[m.member_id] += 1
        script.member_events.append((m.member_id, json.dumps(_member_body(m, numbered[m.member_id]))))
    return script


def _plant_fraud(world: World, pool, members, cases: int, rng, script: Script, send, recorded, later) -> None:
    def plant(rule: str, claim: Claim, *others: str, withdraw: bool = False) -> None:
        at = recorded(claim)
        send(_body(claim, 1, "SUBMIT", at), at)
        found = (rule, frozenset({claim.claim_id, *others}))
        if withdraw:
            at = later(at, 5, 40)
            send(_body(claim, 2, "VOID", at), at)
        (script.withdrawn if withdraw else script.planted).append(found)

    visits = [c for c in pool if c.claim_type != "INPATIENT" and c.procedure_codes and c.paid_amount > 0]
    stays = [c for c in pool if c.claim_type == "INPATIENT" and (c.service_to - c.service_from).days >= 3]
    last_seen: dict[str, dt.date] = defaultdict(lambda: dt.date(2008, 1, 1))
    for c in world.claims:
        if c.service_to:
            last_seen[c.member_id] = max(last_seen[c.member_id], c.service_to)

    for i in range(min(cases, len(visits) // 4)):
        source = visits.pop()
        # Every fourth duplicate is noticed by the provider and cancelled: its alert must close.
        plant(
            "DUPLICATE_BILLING", replace(source, claim_id=f"DUP{i:05d}"), source.claim_id, withdraw=i % 4 == 3
        )

    for i, stay in enumerate(stays[:cases]):
        inside = stay.service_from + rng.randrange(1, (stay.service_to - stay.service_from).days) * DAY
        elsewhere = rng.choice(
            [c.provider_id for c in rng.sample(world.claims, 20) if c.provider_id != stay.provider_id]
        )
        visit = replace(
            rng.choice(visits), claim_id=f"BED{i:05d}", claim_type="OUTPATIENT", member_id=stay.member_id,
            provider_id=elsewhere, service_from=inside, service_to=inside,
        )  # fmt: skip
        plant("INPATIENT_ELSEWHERE", visit, stay.claim_id)

    newest = {m.member_id: m for m in sorted(members, key=lambda m: (m.recorded_at, m.effective_from))}
    dead = {m.member_id for m in members if m.death_date}
    alive = sorted(
        m for m, last in last_seen.items() if m in newest and m not in dead and last < dt.date(2010, 9, 1)
    )
    for i, member_id in enumerate(rng.sample(alive, min(cases, len(alive)))):
        death = last_seen[member_id] + 10 * DAY
        # The newest record wins, so the notice must be newer than everything known so far.
        notice = newest[member_id].with_death(death, told_after_days=rng.randrange(20, 90))
        known = newest[member_id].recorded_at + DAY
        members.append(replace(notice, recorded_at=max(notice.recorded_at, known)))
        day = death + rng.randrange(5, 60) * DAY
        plant(
            "AFTER_DEATH",
            replace(
                rng.choice(visits),
                claim_id=f"RIP{i:05d}",
                member_id=member_id,
                service_from=day,
                service_to=day,
            ),
        )

    for i, member_id in enumerate(rng.sample(world.uncovered, min(cases, len(world.uncovered)))):
        plant("NO_COVERAGE", replace(rng.choice(visits), claim_id=f"NOC{i:05d}", member_id=member_id))

    # "Too expensive" depends on the service: eight deviations above its own median, worked out here
    # from the definition. Where prices are so mixed that this would be absurd, nothing is planted.
    prices: dict[tuple, list[float]] = defaultdict(list)
    for c in world.claims:
        if c.service_group and c.claim_type != "INPATIENT" and c.paid_amount > 0:
            prices[(c.claim_type, c.service_group)].append(math.log(float(c.paid_amount) + 1))
    too_much = {}
    for group, logs in prices.items():
        if len(logs) >= 40:
            middle = statistics.median(logs)
            spread = max(1.4826 * statistics.median(abs(x - middle) for x in logs), 0.1)
            paid = max(math.exp(middle + 8 * spread), 10 * math.exp(middle))
            if paid < 50_000:
                too_much[group] = Decimal(round(paid, 2)).quantize(Decimal("0.01"))
    # Not more than one in 200 claims of a service, or the fakes would become the normal price.
    room = {group: len(prices[group]) // 200 + 1 for group in too_much}
    candidates = []
    for c in visits:
        if room.get((c.claim_type, c.service_group), 0) > 0 and len(candidates) < cases:
            room[(c.claim_type, c.service_group)] -= 1
            candidates.append(c)
    for i, source in enumerate(candidates):
        paid = too_much[(source.claim_type, source.service_group)]
        plant(
            "COST_OUTLIER",
            replace(source, claim_id=f"BIG{i:05d}", procedure_codes=(f"X{i:04d}",), paid_amount=paid),
        )


def _write_answers(events: list[_Event], script: Script) -> None:
    seen: dict[tuple[str, int], str] = {}
    for event in events:
        if event.broken_rule:
            script.refused[event.broken_rule] += 1
            continue
        problems = natural_problems(event.body)
        if problems:
            script.refused.update(problems)
            continue
        version = (event.body["claim_id"], event.body["claim_version"])
        content = json.dumps([event.body["event_type"], event.body["claim"]], sort_keys=True)
        if version in seen:
            if seen[version] == content:
                script.repeats += 1
            else:
                script.conflicts += 1
            continue
        seen[version] = content
        script.versions.add(version)
        best = script.current.get(version[0])
        if best is None or best["claim_version"] < version[1]:
            script.current[version[0]] = event.body
