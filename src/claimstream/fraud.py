"""Fraud alerts that explain themselves and withdraw themselves.

Each rule is one SQL file in `rules/`. For every batch of changes the rules run again, but only
for the members who changed. An alert that no longer holds, because the claim was corrected or
cancelled, is closed rather than left behind for an investigator to waste a day on.
"""

from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass
from functools import reduce
from importlib import resources

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .tables import Tables


@dataclass(frozen=True)
class FraudRule:
    id: str
    severity: str
    title: str
    sql: str


def load_rules() -> list[FraudRule]:
    rules = []
    for file in sorted(resources.files("claimstream.rules").iterdir(), key=lambda f: f.name):
        if file.name.endswith(".sql"):
            text = file.read_text()
            head = dict(re.findall(r"^-- (rule|severity|title): (.+)$", text, re.M))
            rules.append(FraudRule(head["rule"], head["severity"], head["title"], text))
    return rules


def find_alerts(spark: SparkSession, claims: DataFrame, history: DataFrame, peers: DataFrame) -> DataFrame:
    """Runs every rule. `claims` holds the active claims of the members being checked."""
    claims.createOrReplaceTempView("claims")
    history.createOrReplaceTempView("history")
    peers.createOrReplaceTempView("peers")
    found = [
        spark.sql(rule.sql).select(
            F.sha2(F.concat_ws("|", F.lit(rule.id), "case_key"), 256).alias("alert_id"),
            F.lit(rule.id).alias("rule"),
            F.lit(rule.severity).alias("severity"),
            "member_id", "provider_id", "claim_ids", "service_date",
            F.col("amount_at_risk").cast("decimal(14,2)"),
            "evidence", "triggered_at",
        )
        for rule in load_rules()
    ]  # fmt: skip
    return reduce(DataFrame.unionByName, found)


def refresh_alerts(spark: SparkSession, tables: Tables, members: DataFrame) -> None:
    """Brings the alerts of these members in line with their claims as they are now."""
    affected = members.select("member_id").distinct().persist()
    claims = found = source = None
    try:
        claims = (
            tables.read(spark, "silver.claims")
            .join(affected, "member_id", "left_semi")
            .where("status = 'ACTIVE'")
            .persist()
        )
        history = tables.read(spark, "silver.member_history").join(affected, "member_id", "left_semi")
        found = find_alerts(spark, claims, history, tables.read(spark, "ref.peer_baseline")).persist()

        still_open = tables.read(spark, "gold.fraud_alerts").where("status = 'OPEN'")
        outdated = (
            still_open.join(affected, "member_id", "left_semi")
            .join(found.select("alert_id"), "alert_id", "left_anti")
            .select(*found.columns, F.lit(True).alias("_outdated"))
        )
        source = found.withColumn("_outdated", F.lit(False)).unionByName(outdated).persist()
        if source.isEmpty():
            return
        source.createOrReplaceTempView("_alerts")
        spark.sql(f"""
            MERGE INTO {tables["gold.fraud_alerts"]} t USING _alerts s
            ON t.alert_id = s.alert_id AND t.member_id = s.member_id
            WHEN MATCHED AND s._outdated THEN
              UPDATE SET t.status = 'RESOLVED', t.resolved_at = current_timestamp()
            WHEN MATCHED AND (t.status = 'RESOLVED' OR t.evidence <> s.evidence) THEN
              UPDATE SET t.status = 'OPEN', t.resolved_at = NULL, t.claim_ids = s.claim_ids,
                         t.amount_at_risk = s.amount_at_risk, t.evidence = s.evidence
            WHEN NOT MATCHED AND NOT s._outdated THEN INSERT
              (alert_id, rule, severity, status, member_id, provider_id, claim_ids, service_date,
               amount_at_risk, evidence, triggered_at, detected_at)
              VALUES (s.alert_id, s.rule, s.severity, 'OPEN', s.member_id, s.provider_id, s.claim_ids,
                      s.service_date, s.amount_at_risk, s.evidence, s.triggered_at, current_timestamp())""")
    finally:
        for cached in (source, found, claims, affected):
            if cached is not None:
                cached.unpersist()


def alert_delays(alerts: DataFrame, since: dt.datetime) -> DataFrame:
    """Seconds between the moment Kafka received the event that caused an alert and the alert."""
    seconds = F.col("detected_at").cast("double") - F.col("triggered_at").cast("double")
    return alerts.where(F.col("triggered_at") >= F.lit(since)).select(seconds.alias("s")).orderBy("s")


def refresh_baseline(spark: SparkSession, tables: Tables) -> None:
    """What similar claims usually cost. Runs on a schedule, because one batch hardly moves a median."""
    paid = tables.read(spark, "silver.claims").where(
        "status = 'ACTIVE' AND paid_amount > 0 AND service_group IS NOT NULL"
    )
    logs = paid.withColumn("log_paid", F.log(F.col("paid_amount") + 1).cast("double"))
    keys = ["claim_type", "service_group"]
    centre = logs.groupBy(*keys).agg(
        F.count("*").alias("peers"),
        F.percentile("log_paid", F.lit(0.5)).alias("median_log"),
        F.percentile("paid_amount", F.lit(0.5)).cast("decimal(12,2)").alias("median_paid"),
    )
    spread = (
        logs.join(centre, keys)
        .groupBy(*keys)
        # 1.4826 makes the median deviation comparable with a standard deviation. The floor stops
        # services with one fixed price from flagging a difference of a few cents.
        .agg(
            F.greatest(
                F.percentile(F.abs(F.col("log_paid") - F.col("median_log")), F.lit(0.5)) * 1.4826, F.lit(0.1)
            ).alias("spread")
        )
    )
    centre.join(spread, keys).withColumn("computed_at", F.current_timestamp()).createOrReplaceTempView(
        "_peers"
    )
    columns = ", ".join(tables.columns("ref.peer_baseline"))
    spark.sql(f"INSERT OVERWRITE {tables['ref.peer_baseline']} SELECT {columns} FROM _peers")


def nightly(spark: SparkSession, tables: Tables) -> None:
    """New baseline, one full pass so old claims are measured against it as well, and tidy files."""
    refresh_baseline(spark, tables)
    refresh_alerts(spark, tables, tables.read(spark, "silver.claims").select("member_id"))
    tables.compact(spark)
