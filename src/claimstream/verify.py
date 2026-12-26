"""Compares the lakehouse with the answer sheet of a simulated script, table by table."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from . import answers
from .claims import CONFLICT
from .simulate.chaos import Script
from .tables import Tables


@dataclass(frozen=True)
class Check:
    name: str
    expected: object
    found: object
    ok: bool
    cases: int  # how many things were compared


def _final_claims(script: Script) -> dict[str, tuple]:
    out = {}
    for claim_id, body in script.current.items():
        c = body["claim"]
        status = "VOID" if body["event_type"] == "VOID" else "ACTIVE"
        paid = Decimal(str(c["paid_amount"])).quantize(Decimal("0.01"))
        out[claim_id] = (body["claim_version"], status, c["provider_id"], c["service_from"], paid)
    return out


def verify(spark: SparkSession, tables: Tables, script: Script) -> list[Check]:
    checks: list[Check] = []

    def same(name: str, expected, found, cases: int | None = None) -> None:
        """Compares two collections completely, and reports their sizes."""

        def size(x) -> int:
            return x if isinstance(x, int) else sum(x.values()) if isinstance(x, Counter) else len(x)

        checks.append(Check(name, size(expected), size(found), expected == found, cases or size(expected)))

    claims = tables.read(spark, "silver.claims").select(
        "claim_id",
        "claim_version",
        "status",
        "provider_id",
        F.col("service_from").cast("string"),
        "paid_amount",
    )
    same(
        "every claim is at its final version",
        _final_claims(script),
        {r[0]: tuple(r[1:]) for r in claims.collect()},
    )

    versions = [
        tuple(r)
        for r in tables.read(spark, "silver.claim_versions").select("claim_id", "claim_version").collect()
    ]
    same("every version is stored exactly once", sorted(script.versions), sorted(versions))

    refused = script.refused + Counter({CONFLICT: script.conflicts} if script.conflicts else {})
    rules = (
        tables.read(spark, "ops.quarantine")
        .where("dataset = 'claims'")
        .select(F.explode("failed_rules"))
        .collect()
    )
    same("every bad event is held back, for the right reason", refused, Counter(r[0] for r in rules))

    totals = {
        (r.provider_id, r.claim_type, r.service_month): (r.claims, r.members, r.paid)
        for r in tables.read(spark, "gold.provider_month").collect()
    }
    same("provider totals equal a full recount", answers.provider_month(script.current), totals)

    alerts = tables.read(spark, "gold.fraud_alerts").select("rule", "claim_ids", "status").collect()
    is_open = {(a.rule, c) for a in alerts if a.status == "OPEN" for c in a.claim_ids}
    planted = script.planted
    caught = [case for case in planted if all((case[0], c) in is_open for c in case[1])]
    same("every planted fraud is found", len(planted), len(caught))
    left = [case for case in script.withdrawn if all((case[0], c) in is_open for c in case[1])]
    same("alerts for cancelled claims are closed", 0, len(left), cases=len(script.withdrawn))
    return checks


def unplanted_alerts(spark: SparkSession, tables: Tables, script: Script) -> Counter:
    """Open alerts that do not touch a planted claim: false alarms in the built-in world, and
    whatever is naturally odd in the CMS files."""
    known = {(rule, c) for rule, claims in script.planted for c in claims}
    alerts = (
        tables.read(spark, "gold.fraud_alerts").where("status = 'OPEN'").select("rule", "claim_ids").collect()
    )
    return Counter(a.rule for a in alerts if not any((a.rule, c) in known for c in a.claim_ids))
