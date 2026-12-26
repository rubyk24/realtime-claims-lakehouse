"""One self-contained web page with the results of a run. No server and no outside files."""

from __future__ import annotations

import datetime as dt
import json
from importlib import resources
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import codes
from .fraud import load_rules
from .privacy import token
from .simulate.chaos import Script
from .tables import Tables
from .verify import verify


def _member_story(spark: SparkSession, tables: Tables) -> list[dict]:
    """The changes of one member who moved, and whose death was reported after the claims came in."""
    changes = tables.read(spark, "silver.member_changes")
    late = tables.read(spark, "gold.fraud_alerts").where("rule = 'AFTER_DEATH' AND status = 'OPEN'")
    best = (
        changes.join(late.select("member_id").distinct(), "member_id", "left_semi")
        .groupBy("member_id")
        .agg(
            F.count_distinct("state_code", "county_code", "part_b_months").alias("policies"),
            F.count("*").alias("n"),
        )
        .orderBy(F.desc("policies"), "n", "member_id")
        .first()
    )
    if best is None:
        return []
    rows = changes.where(F.col("member_id") == best.member_id).orderBy("recorded_at", "event_id").collect()
    return [
        {
            "from": str(r.effective_from),
            "told": str(r.recorded_at.date()),
            "state": r.state_code,
            "county": r.county_code,
            "partB": r.part_b_months,
            "death": str(r.death_date) if r.death_date else None,
        }
        for r in rows
    ]


def collect(spark: SparkSession, tables: Tables, script: Script | None, live: dict | None) -> dict:
    def one(frame: DataFrame):
        return frame.first()

    log = one(
        tables.read(spark, "ops.batches")
        .where("query = 'silver_claims'")
        .agg(
            *[F.sum(c).alias(c) for c in ("rows_in", "accepted", "corrections", "redelivered", "quarantined")]
        )
    )
    alerts = tables.read(spark, "gold.fraud_alerts").persist()
    titles = {rule.id: (rule.title, rule.severity) for rule in load_rules()}
    summary = {
        r.rule: r
        for r in alerts.groupBy("rule")
        .agg(
            F.count_if(F.col("status") == "OPEN").alias("open"),
            F.count_if(F.col("status") == "RESOLVED").alias("closed"),
            F.sum(F.when(F.col("status") == "OPEN", F.col("amount_at_risk"))).alias("amount"),
        )
        .collect()
    }
    rules = []
    for rule, (title, severity) in titles.items():
        cases = (
            alerts.where((F.col("rule") == rule) & (F.col("status") == "OPEN"))
            .orderBy(F.desc("amount_at_risk"), "alert_id")
            .limit(6)
            .select(
                F.substring(token(F.col("member_id"), b"demo key"), 1, 8).alias("m"),
                "evidence",
                "amount_at_risk",
            )
            .collect()
        )
        found = summary.get(rule)
        rules.append(
            {
                "id": rule,
                "title": title,
                "severity": severity,
                "open": found.open if found else 0,
                "closed": found.closed if found else 0,
                "amount": float(found.amount or 0) if found else 0,
                "cases": [
                    {"member": c.m, "text": c.evidence, "amount": float(c.amount_at_risk)} for c in cases
                ],
            }
        )

    kinds = {
        r.kind: r["count"]
        for r in tables.read(spark, "silver.claims")
        .selectExpr("inline(diagnoses)")
        .groupBy("kind")
        .count()
        .collect()
    }
    held = (
        tables.read(spark, "ops.quarantine")
        .where("dataset = 'claims'")
        .select(F.explode("failed_rules").alias("rule"))
        .groupBy("rule")
        .count()
        .orderBy(F.desc("count"))
        .collect()
    )
    checks = (
        [{"name": c.name, "ok": c.ok, "n": c.cases} for c in verify(spark, tables, script)] if script else []
    )
    return {
        "made": dt.date.today().isoformat(),
        "events": log.asDict(),
        "claims": tables.read(spark, "silver.claims").count(),
        "members": tables.read(spark, "silver.member_history").select("member_id").distinct().count(),
        "rules": sorted(rules, key=lambda r: -r["open"]),
        "planted": len(script.planted) if script else 0,
        "delays": live["delays"] if live else [],
        "rate": live["rate"] if live else None,
        "codes": {
            "clear": sum(kinds.get(k, 0) for k in (codes.EXACT, codes.CLOSE, codes.NARROWED)),
            "person": sum(kinds.get(k, 0) for k in (codes.SEVERAL, codes.COMBINATION)),
            "none": sum(kinds.get(k, 0) for k in (codes.NO_MATCH, codes.UNKNOWN)),
        },
        "held": [{"rule": r["rule"], "n": r["count"]} for r in held],
        "story": _member_story(spark, tables),
        "checks": checks,
    }


def write_report(
    spark: SparkSession,
    tables: Tables,
    out: str | Path,
    script: Script | None = None,
    live: dict | None = None,
) -> None:
    data = json.dumps(collect(spark, tables, script, live)).replace("</", "<\\/")
    page = (resources.files("claimstream") / "report.html").read_text().replace("/*DATA*/null", data)
    out = Path(out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(page)
