"""The streams that connect the layers.

    Kafka ──► bronze ──► silver.claims ──────┬──► gold.fraud_alerts
          └─► bronze ──► silver.member_history ┘
                         silver.claims ──────────► gold.provider_month

Each arrow is its own query with its own checkpoint, so one can fail, restart or be rebuilt
without touching the others.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from . import fraud, gold, members
from .claims import log_batch, process_claims, quarantine
from .contracts import Contract
from .tables import Tables

CLAIMS_TOPIC = "claims.events.v1"
MEMBERS_TOPIC = "members.changes.v1"
LOG_SCHEMA = "key STRING, value STRING, topic STRING, partition INT, offset BIGINT, timestamp TIMESTAMP"
CONTRACTS = Path(__file__).resolve().parents[2] / "contracts"


@dataclass(frozen=True)
class KafkaLog:
    servers: str
    max_per_batch: int = 50_000

    def read(self, spark: SparkSession, topic: str) -> DataFrame:
        return (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", self.servers)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", self.max_per_batch)
            .load()
        )


@dataclass(frozen=True)
class FileLog:
    """The same log as JSON files, one folder per topic. Lets tests and the quick demo run
    everything after Kafka without a broker."""

    root: str
    files_per_batch: int = 1

    def read(self, spark: SparkSession, topic: str) -> DataFrame:
        return (
            spark.readStream.schema(LOG_SCHEMA)
            .option("maxFilesPerTrigger", self.files_per_batch)
            .json(f"{self.root}/{topic}")
        )


class Pipeline:
    """Every step uses `batch.sparkSession`, never `self.spark`: Spark hands each stream its own copy
    of the session, and a temporary view made in one is invisible in the other."""

    def __init__(self, spark: SparkSession, tables: Tables, log: KafkaLog | FileLog, checkpoints: str | Path):
        self.spark, self.tables, self.log = spark, tables, log
        self.checkpoints = Path(checkpoints)
        self.claims_contract = Contract.load(CONTRACTS / "claims.yml")
        self.members_contract = Contract.load(CONTRACTS / "members.yml")
        self.layers: list[list[tuple[str, Callable]]] = [
            [("bronze_members", self._bronze_members), ("bronze_claims", self._bronze_claims)],
            [("silver_members", self._silver_members), ("silver_claims", self._silver_claims)],
            [("gold_alerts", self._gold_alerts), ("gold_provider_month", self._gold_provider_month)],
        ]

    # Bronze: exactly what arrived, plus where it came from.
    def _bronze(self, topic: str, table: str):
        rows = self.log.read(self.spark, topic).select(
            F.col("value").cast("string").alias("value"),
            F.col("topic").alias("source_topic"),
            F.col("partition").alias("source_partition"),
            F.col("offset").alias("source_offset"),
            F.col("timestamp").alias("published_at"),
            F.current_timestamp().alias("ingested_at"),
        )
        return rows.writeStream.format("delta").outputMode("append"), str(
            self.tables.root / table.replace(".", "/")
        )

    def _bronze_claims(self):
        return self._bronze(CLAIMS_TOPIC, "bronze.events")

    def _bronze_members(self):
        return self._bronze(MEMBERS_TOPIC, "bronze.member_events")

    # Silver: checked, deduplicated, corrected.
    def _silver_claims(self):
        def step(batch: DataFrame, batch_id: int) -> None:
            process_claims(batch.sparkSession, self.tables, self.claims_contract, batch, batch_id)

        return self.tables.stream(self.spark, "bronze.events").writeStream.foreachBatch(step), None

    def _silver_members(self):
        def step(batch: DataFrame, batch_id: int) -> None:
            spark, started = batch.sparkSession, dt.datetime.now(dt.UTC)
            checked = self.members_contract.check(batch.drop("ingested_at")).persist()
            is_good = F.size("failed_rules") == 0
            rows_in, refused, accepted, newest = checked.agg(
                F.count("*"),
                F.count_if(~is_good),
                F.count_distinct(F.when(is_good, F.col("event_id"))),
                F.max("published_at"),
            ).first()
            if refused:
                bad = checked.where(~is_good).withColumn("claim_id", F.lit(None).cast("string"))
                quarantine(spark, self.tables, "members", bad)
            if accepted:
                good = checked.where(is_good).dropDuplicates(["event_id"])
                members.add_changes(spark, self.tables, good)
                members.rebuild_history(spark, self.tables, good)
            counts = {
                "rows_in": rows_in, "accepted": accepted, "quarantined": refused,
                "redelivered": rows_in - refused - accepted, "newest_event_at": newest,
            }  # fmt: skip
            log_batch(spark, self.tables, "silver_members", batch_id, started, counts)
            checked.unpersist()

        return self.tables.stream(self.spark, "bronze.member_events").writeStream.foreachBatch(step), None

    # Gold: driven by what changed in silver.
    def _gold_alerts(self):
        # One query for both sources: two queries writing to one table would collide.
        changed = [
            self.tables.stream(self.spark, name, changes=True).select("member_id")
            for name in ("silver.claims", "silver.member_history")
        ]

        def step(batch: DataFrame, batch_id: int) -> None:
            if not batch.isEmpty():
                fraud.refresh_alerts(batch.sparkSession, self.tables, batch)

        return changed[0].union(changed[1]).writeStream.foreachBatch(step), None

    def _gold_provider_month(self):
        def step(batch: DataFrame, batch_id: int) -> None:
            if not batch.isEmpty():
                gold.refresh_provider_month(batch.sparkSession, self.tables, batch)

        return self.tables.stream(self.spark, "silver.claims", changes=True).writeStream.foreachBatch(
            step
        ), None

    def _start(self, name: str, build: Callable, trigger: dict) -> StreamingQuery:
        writer, path = build()
        writer = (
            writer.queryName(name)
            .option("checkpointLocation", str(self.checkpoints / name))
            .trigger(**trigger)
        )
        return writer.start(path) if path else writer.start()

    def catch_up(self, only: set[str] | None = None) -> None:
        """Processes everything that is waiting, layer by layer, and stops."""
        for layer in self.layers:
            running = [
                self._start(name, build, {"availableNow": True})
                for name, build in layer
                if only is None or name in only
            ]
            for query in running:
                query.awaitTermination()

    def run_forever(self, bronze_every: str = "1 second") -> list[StreamingQuery]:
        """Bronze commits at a steady pace; the layers after it start again as soon as they are done.
        Without a pace, bronze would write hundreds of tiny files that slow everything behind it."""
        return [
            self._start(
                name, build, {"processingTime": bronze_every if name.startswith("bronze") else "0 seconds"}
            )
            for layer in self.layers
            for name, build in layer
        ]
