"""Does the design hold with millions of claims? Each question is answered twice: the simple way
and the way this project does it. Prints a Markdown table.

    uv run python bench/scale.py --claims 5000000
"""

from __future__ import annotations

import argparse
import shutil
import statistics
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from claimstream import fraud, gold
from claimstream.session import PROJECT, get_spark
from claimstream.tables import Tables


def many_claims(spark: SparkSession, tables: Tables, n: int) -> DataFrame:
    """n invented claims: 30 a member, 400 providers per million claims, three years."""

    def pick(salt: int, size: int):
        return F.pmod(F.xxhash64("id", F.lit(salt)), F.lit(size))

    day = F.date_add(F.lit("2008-01-01").cast("date"), pick(1, 1090).cast("int"))
    group = F.element_at(
        F.array(*[F.lit(c) for c in ("99213", "85025", "80053", "71020", "93000", "97110")]),
        pick(2, 6).cast("int") + 1,
    )
    price = F.element_at(F.array(*[F.lit(p) for p in (75, 12, 15, 40, 25, 60)]), pick(2, 6).cast("int") + 1)
    base = spark.range(n).select(
        F.format_string("C%010d", "id").alias("claim_id"),
        F.lit(1).alias("claim_version"),
        F.format_string("M%08d", pick(3, n // 30)).alias("member_id"),
        F.format_string("P%06d", pick(4, max(400, n * 400 // 1_000_000))).alias("provider_id"),
        F.lit("OUTPATIENT").alias("claim_type"),
        F.lit("ACTIVE").alias("status"),
        F.lit("SUBMIT").alias("event_type"),
        day.alias("service_from"),
        day.alias("service_to"),
        F.trunc(day, "month").cast("date").alias("service_month"),
        group.alias("service_group"),
        group.alias("procedure_key"),
        (price * (0.8 + pick(5, 400) / 1000)).cast("decimal(12,2)").alias("paid_amount"),
        F.array(F.lit("25000")).alias("diagnosis_codes"),
        F.array(group).alias("procedure_codes"),
        F.current_timestamp().alias("published_at"),
    )
    types = dict(tables.read(spark, "silver.claims").dtypes)
    missing = [
        F.lit(None).cast(types[c]).alias(c) for c in tables.columns("silver.claims") if c not in base.columns
    ]
    return base.select("*", *missing).select(*tables.columns("silver.claims"))


def timed(work, repeat: int) -> float:
    times = []
    for i in range(repeat):
        began = time.perf_counter()
        work(i)
        times.append(time.perf_counter() - began)
    return statistics.median(times)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--claims", type=int, default=5_000_000)
    parser.add_argument("--changes", type=int, default=1_000)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--memory", default="8g")
    args = parser.parse_args()

    spark = get_spark("scale", profile="bulk", memory=args.memory)
    root = PROJECT / "lake" / "scale"
    shutil.rmtree(root, ignore_errors=True)
    lakes: dict[bool, Tables] = {}
    for marks in (False, True):
        key = "spark.databricks.delta.properties.defaults.enableDeletionVectors"
        spark.conf.set(key, str(marks).lower())
        tables = lakes[marks] = Tables(Path(root) / f"marks_{marks}").create(spark)
        many_claims(spark, tables, args.claims).createOrReplaceTempView("_many")
        spark.sql(f"INSERT INTO {tables['silver.claims']} SELECT * FROM _many")
        spark.sql(f"OPTIMIZE {tables['silver.claims']}")
    tables = lakes[True]
    files = spark.sql(f"DESCRIBE DETAIL {tables['silver.claims']}").first()
    print(
        f"\n{args.claims:,} claims in {files.numFiles} files, {files.sizeInBytes / 1e6:,.0f} MB; {args.changes:,} corrections\n"
    )

    def corrections(lake: Tables, round: int) -> DataFrame:
        chosen = lake.read(spark, "silver.claims").where(
            F.pmod(F.xxhash64("claim_id", F.lit(round)), F.lit(args.claims // args.changes)) == 0
        )
        changed = chosen.withColumns(
            {"claim_version": F.lit(round + 2), "paid_amount": F.col("paid_amount") + 1}
        )
        return changed.select(*lake.columns("silver.claims")).persist()

    def merge(lake: Tables):
        def work(round: int) -> None:
            rows = corrections(lake, round)
            rows.count()
            began.append(time.perf_counter())
            lake.upsert(
                spark, "silver.claims", rows, ["claim_id"], when_matched="s.claim_version > t.claim_version"
            )
            ended.append(time.perf_counter())
            rows.unpersist()

        return work

    def measure_merge(lake: Tables) -> float:
        began.clear(), ended.clear()
        timed(merge(lake), args.repeat)
        return statistics.median(e - b for b, e in zip(began, ended, strict=True))

    began: list[float] = []
    ended: list[float] = []
    results = []
    results.append((
        f"Apply {args.changes:,} corrections",
        "rewrite the files they are in", measure_merge(lakes[False]),
        "mark the old rows (deletion vectors)", measure_merge(lakes[True]),
    ))  # fmt: skip

    touched = corrections(tables, 99)
    touched.count()

    def recount(_):
        rows = tables.read(spark, "silver.claims").where("status = 'ACTIVE'").groupBy(*gold.GROUP)
        rows.agg(F.count("*"), F.count_distinct("member_id"), F.sum("paid_amount")).write.format("noop").mode(
            "overwrite"
        ).save()

    gold.refresh_provider_month(spark, tables, tables.read(spark, "silver.claims"))
    results.append((
        "Update provider totals",
        "count everything again", timed(recount, args.repeat),
        "recount only the groups that changed", timed(lambda _: gold.refresh_provider_month(spark, tables, touched), args.repeat),
    ))  # fmt: skip

    fraud.refresh_baseline(spark, tables)
    everyone = tables.read(spark, "silver.claims").select("member_id")
    fraud.refresh_alerts(spark, tables, everyone)
    results.append((
        "Update fraud alerts",
        "check every member again", timed(lambda _: fraud.refresh_alerts(spark, tables, everyone), args.repeat),
        "check only members who changed", timed(lambda _: fraud.refresh_alerts(spark, tables, touched), args.repeat),
    ))  # fmt: skip

    print("| Task | The simple way | Seconds | This project | Seconds | Faster |")
    print("|---|---|---:|---|---:|---:|")
    for task, simple, slow, ours, fast in results:
        print(f"| {task} | {simple} | {slow:.1f} | {ours} | {fast:.1f} | {slow / fast:.0f}x |")
    spark.stop()
    shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
