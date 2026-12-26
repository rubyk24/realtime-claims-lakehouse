"""Member history on two time axes.

* `effective_from`: when a change is true in the real world.
* `recorded_at`: when we were told about it.

News arrives late and out of order, so instead of patching rows ("close the old one, open a
new one"), the timeline of every member mentioned in a batch is rebuilt from the full list of
changes. A late change simply lands in the right place, and running it twice changes nothing.
"""

from __future__ import annotations

import datetime as dt

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .tables import Tables

# Facts about the person: the latest news is true for every period.
FACTS = ["birth_date", "death_date", "sex"]
# Policy details that hold for a period of time.
POLICY = ["state_code", "county_code", "part_a_months", "part_b_months"]
END_OF_TIME = dt.date(9999, 12, 31)


def build_history(changes: DataFrame) -> DataFrame:
    """One row per member and period, with no gaps and no overlaps, from changes in any order."""
    newest_first = [F.col("recorded_at").desc(), F.col("event_id").desc()]
    per_period = Window.partitionBy("member_id", "effective_from").orderBy(*newest_first)
    timeline = Window.partitionBy("member_id").orderBy("effective_from")
    news = Window.partitionBy("member_id").orderBy(F.col("recorded_at"), F.col("event_id"))
    whole_member = news.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)

    # Every event carries the whole record, so the newest one wins outright. A death that was
    # reported by mistake is undone by the next event without it.
    facts = {c: F.last(c).over(whole_member) for c in FACTS}
    facts["published_at"] = F.max("published_at").over(whole_member)
    policy_hash = F.sha2(
        F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in POLICY]), 256
    )

    latest_per_period = (
        changes.withColumns(facts)
        .withColumn("_rank", F.row_number().over(per_period))
        .where("_rank = 1")
        .withColumn("_policy", policy_hash)
    )
    # Two periods in a row with the same policy are one period.
    starts = latest_per_period.withColumn("_before", F.lag("_policy").over(timeline)).where(
        "_before IS NULL OR _before <> _policy"
    )
    history = starts.withColumn("valid_to", F.lead("effective_from").over(timeline)).withColumn(
        "is_current", F.col("valid_to").isNull()
    )
    kept = ["valid_to", *FACTS, *POLICY, "recorded_at"]
    row_hash = F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in kept]), 256)
    return history.select(
        "member_id",
        F.col("effective_from").alias("valid_from"),
        F.coalesce("valid_to", F.lit(END_OF_TIME)).alias("valid_to"),
        "is_current",
        *FACTS,
        *POLICY,
        "recorded_at",
        "published_at",
        row_hash.alias("row_hash"),
    )


def add_changes(spark: SparkSession, tables: Tables, changes: DataFrame) -> None:
    """Stores new changes once each. `changes` must hold the columns of silver.member_changes."""
    tables.upsert(spark, "silver.member_changes", changes, ["member_id", "event_id"])


def rebuild_history(spark: SparkSession, tables: Tables, member_ids: DataFrame) -> None:
    """Recomputes the timeline of these members and applies only what differs."""
    affected = member_ids.select("member_id").distinct()
    changes = tables.read(spark, "silver.member_changes").join(affected, "member_id", "left_semi")
    fresh = build_history(changes)
    existing = tables.read(spark, "silver.member_history").join(affected, "member_id", "left_semi")
    gone = existing.join(fresh, ["member_id", "valid_from"], "left_anti")

    fresh.withColumn("_gone", F.lit(False)).unionByName(
        gone.withColumn("_gone", F.lit(True))
    ).createOrReplaceTempView("_history")
    columns = tables.columns("silver.member_history")
    spark.sql(f"""
        MERGE INTO {tables["silver.member_history"]} t USING _history s
        ON t.member_id = s.member_id AND t.valid_from = s.valid_from
        WHEN MATCHED AND s._gone THEN DELETE
        WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET {", ".join(f"t.{c} = s.{c}" for c in columns)}
        WHEN NOT MATCHED AND NOT s._gone THEN INSERT ({", ".join(columns)})
             VALUES ({", ".join(f"s.{c}" for c in columns)})""")


def member_on(
    spark: SparkSession, tables: Tables, member_id: str, on: dt.date, known_at: dt.datetime | None = None
) -> DataFrame:
    """The policy in force on a date, as we know it today or as we knew it at `known_at`."""
    if known_at is None:
        history = tables.read(spark, "silver.member_history").where(F.col("member_id") == member_id)
    else:
        changes = tables.read(spark, "silver.member_changes").where(F.col("member_id") == member_id)
        history = build_history(changes.where(F.col("recorded_at") <= F.lit(known_at)))
    return history.where((F.col("valid_from") <= F.lit(on)) & (F.col("valid_to") > F.lit(on)))
