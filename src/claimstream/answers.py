"""The expected results, worked out in plain Python. Used by the tests and by `claimstream verify`."""

from __future__ import annotations

import datetime as dt
from collections import defaultdict
from decimal import Decimal


def natural_problems(body: dict) -> list[str]:
    """The contract by hand, for problems that are already in the source data."""
    claim, problems = body["claim"], []
    for name in ("service_from", "service_to", "provider_id"):
        if not claim[name]:
            problems.append(f"{name}.required")
    if claim["paid_amount"] < 0:
        problems.append("paid_amount.min")
    if claim["service_from"] and claim["service_to"] and claim["service_from"] > claim["service_to"]:
        problems.append("service_dates_in_order")
    return problems


def provider_month(current: dict[str, dict]) -> dict[tuple[str, str, dt.date], tuple[int, int, Decimal]]:
    """(provider, claim type, month) → (claims, members, paid)"""
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for body in current.values():
        if body["event_type"] != "VOID":
            claim = body["claim"]
            month = dt.date.fromisoformat(claim["service_from"]).replace(day=1)
            groups[(claim["provider_id"], claim["claim_type"], month)].append(claim)
    return {
        key: (
            len(claims),
            len({c["member_id"] for c in claims}),
            sum((Decimal(str(c["paid_amount"])) for c in claims), Decimal(0)).quantize(Decimal("0.01")),
        )
        for key, claims in groups.items()
    }
