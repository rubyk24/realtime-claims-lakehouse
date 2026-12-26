"""Provider totals that follow every correction without recounting everything.

The change feed of `silver.claims` gives each changed row twice: as it was and as it is. Both
are needed. When a correction moves a claim from March to April, or to another provider, the
group it *left* must be recounted too, or its old amount stays there forever.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .tables import Tables

GROUP = ["provider_id", "claim_type", "service_month"]


def refresh_provider_month(spark: SparkSession, tables: Tables, changes: DataFrame) -> None:
    groups = changes.select(*GROUP).distinct().persist()
    try:
        claims = tables.read(spark, "silver.claims").where("status = 'ACTIVE'")
        totals = (
            claims.join(F.broadcast(groups), GROUP, "left_semi")
            .groupBy(*GROUP)
            .agg(
                F.count("*").alias("claims"),
                F.count_distinct("member_id").alias("members"),
                F.sum("paid_amount").cast("decimal(18,2)").alias("paid"),
            )
        )
        # A group without a row in `totals` has lost its last claim and must disappear.
        groups.join(totals, GROUP, "left").createOrReplaceTempView("_totals")
        spark.sql(f"""
            MERGE INTO {tables["gold.provider_month"]} t USING _totals s
            ON {" AND ".join(f"t.{c} = s.{c}" for c in GROUP)}
            WHEN MATCHED AND s.claims IS NULL THEN DELETE
            WHEN MATCHED AND (t.claims <> s.claims OR t.members <> s.members OR t.paid <> s.paid) THEN
              UPDATE SET t.claims = s.claims, t.members = s.members, t.paid = s.paid
            WHEN NOT MATCHED AND s.claims IS NOT NULL THEN
              INSERT (provider_id, claim_type, service_month, claims, members, paid)
              VALUES (s.provider_id, s.claim_type, s.service_month, s.claims, s.members, s.paid)""")
    finally:
        groups.unpersist()
