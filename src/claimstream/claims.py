"""Bronze to silver: every claim version stored once, and the right version on top.

Kafka delivers at least once, Spark may repeat a batch after a crash, and corrections can
overtake the claim they correct. Three rules make the result the same in every case:

1. A version is identified by (claim_id, claim_version), so a repeat has nowhere to go.
2. A version replaces the current one only if its number is higher, so order does not matter.
3. Every write can be repeated without effect. A batch that died halfway is simply run again.

Rule 3 has a trap. After a crash, a version can already be in `claim_versions` while the
current claim was never updated. Treating it as "seen before" would lose it, so a message is
only called a repeat if it was stored from a *different* place in the log.
"""

from __future__ import annotations

import datetime as dt

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from . import codes
from .contracts import Contract
from .tables import SCHEMAS, Tables

CONFLICT = "claim_version.conflict"
FIX_PREFIX = "fix-"

_CONTENT = [
    "event_type", "claim_type", "member_id", "provider_id", "service_from", "service_to",
    "service_group", "paid_amount", "diagnosis_codes", "procedure_codes",
]  # fmt: skip
_LOG_POSITION = ["source_topic", "source_partition", "source_offset"]


def content_hash() -> object:
    def text(name: str):
        column = F.col(name)
        column = F.concat_ws(",", column) if name.endswith("_codes") else column.cast("string")
        return F.coalesce(column, F.lit("~"))

    return F.sha2(F.concat_ws("|", *[text(c) for c in _CONTENT]), 256)


def judge(accepted: DataFrame, stored: DataFrame) -> DataFrame:
    """Labels each accepted event NEW, REPEAT (same version, same content) or CONFLICT (same
    version, different content: two systems disagree and a person must look).

    `outdated` marks versions that were already overtaken by a newer one when they arrived."""
    version = Window.partitionBy("claim_id", "claim_version").orderBy("published_at", *_LOG_POSITION)
    earlier = stored.select(
        "claim_id", "claim_version", F.col("content_hash").alias("_stored_hash"),
        *[F.col(c).alias(f"_stored_{c}") for c in _LOG_POSITION],
    )  # fmt: skip
    top = stored.groupBy("claim_id").agg(F.max("claim_version").alias("_top"))
    same_message = F.lit(True)
    for c in _LOG_POSITION:
        same_message = same_message & (F.col(c) == F.col(f"_stored_{c}"))
    seen_elsewhere = F.col("_stored_hash").isNotNull() & ~same_message
    highest = F.max("claim_version").over(Window.partitionBy("claim_id"))
    return (
        accepted.withColumn("content_hash", content_hash())
        .withColumn("_place", F.row_number().over(version))
        .withColumn("_first_hash", F.first("content_hash").over(version))
        .withColumn("_highest", highest)
        .join(earlier, ["claim_id", "claim_version"], "left")
        .join(top, "claim_id", "left")
        .withColumn("outdated", F.col("claim_version") < F.greatest("_highest", "_top"))
        .withColumn(
            "verdict",
            F.when(F.col("content_hash") != F.coalesce("_stored_hash", "_first_hash"), "CONFLICT")
            .when(seen_elsewhere | (F.col("_stored_hash").isNull() & (F.col("_place") > 1)), "REPEAT")
            .otherwise("NEW"),
        )
    )


def quarantine(spark: SparkSession, tables: Tables, dataset: str, rejected: DataFrame) -> None:
    rows = rejected.withColumns(
        {
            "quarantine_id": F.sha2(F.concat_ws("|", *_LOG_POSITION), 256),
            "dataset": F.lit(dataset),
            "status": F.lit("OPEN"),
            "released_by": F.lit(None).cast("string"),
            "quarantined_at": F.current_timestamp(),
        }
    )
    tables.upsert(spark, "ops.quarantine", rows, ["quarantine_id"], partition=("dataset", dataset))


def _release_fixed(spark: SparkSession, tables: Tables, dataset: str, new: DataFrame) -> None:
    fixes = new.where(F.col("event_id").startswith(FIX_PREFIX)).select(
        F.expr(f"substring(event_id, {len(FIX_PREFIX) + 1})").alias("quarantine_id"), "event_id"
    )
    fixes.createOrReplaceTempView("_fixes")
    spark.sql(f"""
        MERGE INTO {tables["ops.quarantine"]} t USING _fixes s
        ON t.quarantine_id = s.quarantine_id AND t.dataset = '{dataset}'
        WHEN MATCHED AND t.status = 'OPEN' THEN UPDATE SET t.status = 'RELEASED', t.released_by = s.event_id""")


def process_claims(
    spark: SparkSession, tables: Tables, contract: Contract, batch: DataFrame, batch_id: int
) -> None:
    """One micro-batch. Safe to run again from the top at any point."""
    started = dt.datetime.now(dt.UTC)
    checked = contract.check(batch.drop("ingested_at")).persist()
    accepted = checked.where(F.size("failed_rules") == 0)
    ids = accepted.select("claim_id").distinct()
    stored = tables.read(spark, "silver.claim_versions").join(ids, "claim_id", "left_semi")
    judged = judge(accepted, stored).persist()
    try:
        is_new = F.col("verdict") == "NEW"
        arrived = checked.agg(
            F.count("*"), F.count_if(F.size("failed_rules") > 0), F.max("published_at")
        ).first()
        rows_in, refused, newest_event_at = arrived
        new_rows, conflicting, repeats, corrections, outdated, fixes = judged.agg(
            F.count_if(is_new),
            F.count_if(F.col("verdict") == "CONFLICT"),
            F.count_if(F.col("verdict") == "REPEAT"),
            F.count_if(is_new & (F.col("claim_version") > 1)),
            F.count_if(is_new & F.col("outdated")),
            F.count_if(is_new & F.col("event_id").startswith(FIX_PREFIX)),
        ).first()
        if not rows_in:
            return

        if refused or conflicting:
            columns = ["failed_rules", "value", "claim_id", *_LOG_POSITION, "published_at"]
            conflicts = judged.where("verdict = 'CONFLICT'").withColumn(
                "failed_rules", F.array(F.lit(CONFLICT))
            )
            held = (
                checked.where(F.size("failed_rules") > 0)
                .select(columns)
                .unionByName(conflicts.select(columns))
            )
            quarantine(spark, tables, contract.dataset, held)

        if new_rows:
            new = judged.where("verdict = 'NEW'")
            # `judge` has just compared with what is stored, so the missing rows are known and a
            # plain append will do. That is several times cheaper than a second MERGE.
            missing = new.where("_stored_hash IS NULL")
            tables.append_once(spark, "silver.claim_versions", missing, "silver_claims", batch_id)
            crosswalk = tables.read(spark, "ref.icd9_to_icd10")
            newest = Window.partitionBy("claim_id").orderBy(F.col("claim_version").desc())
            latest = new.withColumn("_newest", F.row_number().over(newest)).where("_newest = 1")
            current = codes.translate(latest, crosswalk).withColumns(
                {
                    "status": F.when(F.col("event_type") == "VOID", "VOID").otherwise("ACTIVE"),
                    "service_month": F.trunc("service_from", "month").cast("date"),
                    "procedure_key": F.concat_ws(",", F.array_sort(F.array_distinct("procedure_codes"))),
                }
            )
            tables.upsert(
                spark,
                "silver.claims",
                current,
                ["claim_id"],
                when_matched="s.claim_version > t.claim_version",
            )
        if fixes:
            _release_fixed(spark, tables, contract.dataset, judged.where("verdict = 'NEW'"))

        counts = {
            "rows_in": rows_in, "accepted": new_rows, "quarantined": refused + conflicting,
            "redelivered": repeats, "corrections": corrections, "arrived_late": outdated,
            "newest_event_at": newest_event_at,
        }  # fmt: skip
        log_batch(spark, tables, "silver_claims", batch_id, started, counts)
    finally:
        judged.unpersist()
        checked.unpersist()


def log_batch(
    spark: SparkSession, tables: Tables, query: str, batch_id: int, started: dt.datetime, counts: dict
) -> None:
    columns = tables.columns("ops.batches")
    row = dict.fromkeys(columns, 0) | counts | {
        "query": query, "batch_id": batch_id, "started_at": started, "finished_at": dt.datetime.now(dt.UTC),
    }  # fmt: skip
    rows = spark.createDataFrame([tuple(row[c] for c in columns)], SCHEMAS["ops.batches"][0])
    tables.append_once(spark, "ops.batches", rows, query, batch_id)
