"""Role-based views: the same table, with only the detail a role needs.

Tokens use HMAC-SHA256 with a secret key, not a plain hash. Member numbers follow a pattern, so
anyone could hash all of them and look a person up; without the key that does not work.
"""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass
from pathlib import Path

import yaml
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from .tables import Tables

POLICY = Path(__file__).resolve().parents[2] / "contracts" / "privacy.yml"
KEY_VARIABLE = "CLAIMSTREAM_TOKEN_KEY"


def token(value: Column, key: bytes) -> Column:
    """HMAC-SHA256 built from Spark's own `sha2`, so there is no slow Python function per row."""
    block = key if len(key) <= 64 else hashlib.sha256(key).digest()
    block = block.ljust(64, b"\0")
    inner = F.lit(bytearray(b ^ 0x36 for b in block))
    outer = F.lit(bytearray(b ^ 0x5C for b in block))
    message = F.unhex(F.sha2(F.concat(inner, F.encode(value.cast("string"), "UTF-8")), 256))
    return F.sha2(F.concat(outer, message), 256)


@dataclass(frozen=True)
class Policy:
    roles: dict[str, str]
    tables: dict[str, dict[str, dict[str, str]]]
    small_groups: dict[str, dict]

    @classmethod
    def load(cls, path: str | Path = POLICY) -> Policy:
        spec = yaml.safe_load(Path(path).read_text())
        return cls(spec["roles"], spec["tables"], spec.get("small_groups", {}))

    def view(
        self, spark: SparkSession, tables: Tables, name: str, role: str, key: str | None = None
    ) -> DataFrame:
        if role not in self.roles:
            raise PermissionError(f"unknown role {role!r}; known roles: {', '.join(self.roles)}")
        rows = tables.read(spark, name)
        masked = {}
        for column, levels in self.tables.get(name, {}).items():
            level = levels.get(role, "show")
            if level == "hide":
                masked[column] = F.lit(None).cast(rows.schema[column].dataType)
            elif level == "year":
                masked[column] = F.year(column)
            elif level == "token":
                secret = key or os.environ.get(KEY_VARIABLE)
                if not secret:
                    raise PermissionError(f"set {KEY_VARIABLE} to create tokens")
                masked[column] = token(F.col(column), secret.encode())
        rows = rows.withColumns(masked) if masked else rows

        group = self.small_groups.get(name)
        if group and role in group["for"]:
            enough = F.col(group["count"]) >= group["at_least"]
            rows = rows.withColumn("_enough", enough).withColumns(
                {c: F.when(F.col("_enough"), F.col(c)) for c in group["columns"]}
            )
            rows = rows.withColumnRenamed("_enough", "shown")
        return rows
