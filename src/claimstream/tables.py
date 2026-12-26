"""Every table in the lakehouse, in one place."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

_SOURCE = "source_topic STRING, source_partition INT, source_offset BIGINT, published_at TIMESTAMP"
_CLAIM = """
  claim_id STRING, claim_version INT, event_id STRING, event_type STRING, event_time TIMESTAMP,
  claim_type STRING, member_id STRING, provider_id STRING, service_from DATE, service_to DATE,
  service_group STRING, paid_amount DECIMAL(12,2),
  diagnosis_codes ARRAY<STRING>, procedure_codes ARRAY<STRING>, content_hash STRING"""

# name → (columns, layout).
# * CLUSTER BY keeps rows that are looked up together in the same files, so a MERGE for a few
#   thousand claims opens a few files instead of all of them.
# * PARTITIONED BY is used where two streams write to one table. Delta refuses a commit if someone
#   else changed files it may have read; with a partition per stream they never overlap.
SCHEMAS: dict[str, tuple[str, str]] = {
    "bronze.events": (f"value STRING, {_SOURCE}, ingested_at TIMESTAMP", ""),
    "bronze.member_events": (f"value STRING, {_SOURCE}, ingested_at TIMESTAMP", ""),
    "silver.claim_versions": (f"{_CLAIM}, warnings ARRAY<STRING>, {_SOURCE}", "CLUSTER BY (claim_id)"),
    "silver.claims": (
        f"""{_CLAIM}, status STRING, service_month DATE, procedure_key STRING,
            diagnoses ARRAY<STRUCT<icd9: STRING, kind: STRING, icd10: ARRAY<STRING>>>,
            needs_code_review BOOLEAN, {_SOURCE}""",
        "CLUSTER BY (member_id)",
    ),
    "silver.member_changes": (
        f"""event_id STRING, member_id STRING, effective_from DATE, recorded_at TIMESTAMP,
            birth_date DATE, death_date DATE, sex STRING, state_code STRING, county_code STRING,
            part_a_months INT, part_b_months INT, {_SOURCE}""",
        "CLUSTER BY (member_id)",
    ),
    "silver.member_history": (
        """member_id STRING, valid_from DATE, valid_to DATE, is_current BOOLEAN,
           birth_date DATE, death_date DATE, sex STRING, state_code STRING, county_code STRING,
           part_a_months INT, part_b_months INT, recorded_at TIMESTAMP, published_at TIMESTAMP,
           row_hash STRING""",
        "CLUSTER BY (member_id)",
    ),
    "ref.icd9_to_icd10": (
        "icd9 STRING, kind STRING, icd10 ARRAY<STRING>, all_candidates ARRAY<STRING>, needs_review BOOLEAN",
        "",
    ),
    "ref.peer_baseline": (
        "claim_type STRING, service_group STRING, peers BIGINT, median_log DOUBLE, spread DOUBLE, "
        "median_paid DECIMAL(12,2), computed_at TIMESTAMP",
        "",
    ),
    "gold.fraud_alerts": (
        """alert_id STRING, rule STRING, severity STRING, status STRING,
           member_id STRING, provider_id STRING, claim_ids ARRAY<STRING>, service_date DATE,
           amount_at_risk DECIMAL(14,2), evidence STRING,
           triggered_at TIMESTAMP, detected_at TIMESTAMP, resolved_at TIMESTAMP""",
        "CLUSTER BY (member_id)",
    ),
    "gold.provider_month": (
        """provider_id STRING, claim_type STRING, service_month DATE,
           claims BIGINT, members BIGINT, paid DECIMAL(18,2)""",
        "CLUSTER BY (provider_id)",
    ),
    "ops.quarantine": (
        f"""quarantine_id STRING, dataset STRING, failed_rules ARRAY<STRING>, value STRING, claim_id STRING,
            status STRING, released_by STRING, quarantined_at TIMESTAMP, {_SOURCE}""",
        "PARTITIONED BY (dataset)",
    ),
    "ops.batches": (
        """query STRING, batch_id BIGINT, rows_in BIGINT, accepted BIGINT, quarantined BIGINT,
           redelivered BIGINT, corrections BIGINT, arrived_late BIGINT,
           started_at TIMESTAMP, finished_at TIMESTAMP, newest_event_at TIMESTAMP""",
        "PARTITIONED BY (query)",
    ),
}


class Tables:
    """Turns a logical name such as `silver.claims` into something Spark SQL can use.

    Locally tables are folders under `root`. With a catalog name (Unity Catalog on Databricks)
    the same code uses three-part names instead.
    """

    def __init__(self, root: str | Path | None = None, catalog: str | None = None):
        if (root is None) == (catalog is None):
            raise ValueError("give either a root folder or a catalog name")
        self.root = Path(root).resolve() if root else None
        self.catalog = catalog

    def __getitem__(self, name: str) -> str:
        if name not in SCHEMAS:
            raise KeyError(f"unknown table {name!r}")
        if self.catalog:
            return f"{self.catalog}.{name}"
        return f"delta.`{self.root / name.replace('.', '/')}`"

    def create(self, spark: SparkSession) -> Tables:
        for name, (columns, layout) in SCHEMAS.items():
            spark.sql(f"CREATE TABLE IF NOT EXISTS {self[name]} ({columns}) USING DELTA {layout}")
        return self

    def compact(self, spark: SparkSession) -> None:
        """Merges small files and puts rows in clustering order. Streams reading a table's change
        feed do not notice, because no row changes."""
        for name, (_, layout) in SCHEMAS.items():
            if layout.startswith("CLUSTER") or name.startswith("bronze"):
                spark.sql(f"OPTIMIZE {self[name]}")

    def read(self, spark: SparkSession, name: str) -> DataFrame:
        return spark.sql(f"SELECT * FROM {self[name]}")

    def columns(self, name: str) -> list[str]:
        depth, start, parts, text = 0, 0, [], SCHEMAS[name][0]
        for i, char in enumerate(text):
            depth += char in "<("
            depth -= char in ">)"
            if char == "," and depth == 0:
                parts.append(text[start:i])
                start = i + 1
        return [part.split()[0] for part in [*parts, text[start:]]]

    def upsert(
        self,
        spark: SparkSession,
        name: str,
        rows: DataFrame,
        key: list[str],
        *,
        when_matched: str = "",
        partition: tuple[str, str] | None = None,
    ) -> None:
        """MERGE `rows` on `key`. Existing rows change only if `when_matched` holds (t = table,
        s = new rows); without it this is insert-only, which makes repeating it harmless.
        `partition` is the (column, value) this stream owns in a table it shares."""
        columns = self.columns(name)
        rows.select(*columns).createOrReplaceTempView("_rows")
        match = [f"t.{c} = s.{c}" for c in key]
        if partition:
            match.append(f"t.{partition[0]} = '{partition[1]}'")
        update = ""
        if when_matched:
            changes = ", ".join(f"t.{c} = s.{c}" for c in columns)
            update = f"WHEN MATCHED AND {when_matched} THEN UPDATE SET {changes}"
        spark.sql(f"""
            MERGE INTO {self[name]} t USING _rows s ON {" AND ".join(match)}
            {update}
            WHEN NOT MATCHED THEN INSERT ({", ".join(columns)})
                 VALUES ({", ".join(f"s.{c}" for c in columns)})""")

    def append_once(
        self, spark: SparkSession, name: str, rows: DataFrame, writer: str, batch_id: int
    ) -> None:
        """Appends the rows of a batch, or does nothing if this batch was already written.

        Delta remembers the last batch number per writer. The writer's name includes the id of the
        streaming query, which is new when a checkpoint is deleted; otherwise a stream that starts
        again from batch 0 would find its numbers "already written" and silently skip its data."""
        query_id = spark.sparkContext.getLocalProperty("sql.streaming.queryId") or "direct"
        writer_options = {"txnAppId": f"{writer}/{query_id}", "txnVersion": str(batch_id)}
        out = rows.select(*self.columns(name)).write.format("delta").mode("append").options(**writer_options)
        if self.catalog:
            out.saveAsTable(self[name])
        else:
            out.save(str(self.root / name.replace(".", "/")))

    def stream(self, spark: SparkSession, name: str, *, changes: bool = False, max_files: int = 200):
        reader = spark.readStream.format("delta").option("maxFilesPerTrigger", max_files)
        if changes:
            reader = reader.option("readChangeFeed", "true").option("startingVersion", 0)
        if self.catalog:
            return reader.table(self[name])
        return reader.load(str(self.root / name.replace(".", "/")))
