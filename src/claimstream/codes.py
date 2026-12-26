"""ICD-9 to ICD-10 diagnosis codes, using the official General Equivalence Mappings (GEMs).

The hard part is that the map is not one-to-one: ICD-10 has five times as many codes. A claim
therefore gets a mapping *and* how far it can be trusted. When there are several candidates the
reverse map is used to narrow them: a candidate that does not map back to the original code is
a weaker translation. Whatever is still unclear is marked for a human coder instead of guessed.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .tables import Tables

EXACT = "EXACT"  # one candidate, identical meaning
CLOSE = "CLOSE"  # one candidate, close in meaning
NARROWED = "NARROWED"  # several candidates, only one maps back
SEVERAL = "SEVERAL"  # several candidates left: a person decides
COMBINATION = "COMBINATION"  # needs two or more ICD-10 codes together
NO_MATCH = "NO_MATCH"  # officially has no ICD-10 equivalent
UNKNOWN = "UNKNOWN"  # not a valid ICD-9 code at all
NEEDS_REVIEW = (SEVERAL, COMBINATION, NO_MATCH, UNKNOWN)


def read_gem(spark: SparkSession, path: str | Path) -> DataFrame:
    """A GEM line is `source target flags`; the five flags are approximate, no map, combination,
    scenario and choice list."""
    part = F.split(F.trim("value"), r"\s+")
    flags = part[2]
    return spark.read.text(str(path)).select(
        part[0].alias("source"),
        part[1].alias("target"),
        (F.substring(flags, 1, 1) == "1").alias("approximate"),
        (F.substring(flags, 2, 1) == "1").alias("no_map"),
        (F.substring(flags, 3, 1) == "1").alias("combination"),
    )


def build_crosswalk(forward: DataFrame, backward: DataFrame) -> DataFrame:
    """One row per ICD-9 code: the usable ICD-10 codes, all candidates and the kind of match."""
    maps_back = backward.where(~F.col("no_map")).select(
        F.col("target").alias("source"), F.col("source").alias("target"), F.lit(True).alias("round_trip")
    )
    per_code = (
        forward.join(maps_back.distinct(), ["source", "target"], "left")
        .groupBy(F.col("source").alias("icd9"))
        .agg(
            F.sort_array(F.collect_set(F.when(~F.col("no_map"), F.col("target")))).alias("all_candidates"),
            F.sort_array(F.collect_set(F.when(F.col("round_trip"), F.col("target")))).alias("back"),
            F.bool_or("combination").alias("combination"),
            F.bool_or("approximate").alias("approximate"),
        )
    )
    candidates = F.size("all_candidates")
    kind = (
        F.when(candidates == 0, NO_MATCH)
        .when(F.col("combination"), COMBINATION)
        .when((candidates == 1) & ~F.col("approximate"), EXACT)
        .when(candidates == 1, CLOSE)
        .when(F.size("back") == 1, NARROWED)
        .otherwise(SEVERAL)
    )
    return per_code.withColumn("kind", kind).select(
        "icd9",
        "kind",
        F.when(F.col("kind") == NARROWED, F.col("back")).otherwise(F.col("all_candidates")).alias("icd10"),
        "all_candidates",
        F.col("kind").isin(*NEEDS_REVIEW).alias("needs_review"),
    )


def load_crosswalk(spark: SparkSession, tables: Tables, forward: str | Path, backward: str | Path) -> None:
    crosswalk = build_crosswalk(read_gem(spark, forward), read_gem(spark, backward))
    crosswalk.createOrReplaceTempView("_crosswalk")
    spark.sql(
        f"INSERT OVERWRITE {tables['ref.icd9_to_icd10']} SELECT icd9, kind, icd10, all_candidates, needs_review FROM _crosswalk"
    )


def translate(claims: DataFrame, crosswalk: DataFrame, key: str = "claim_id") -> DataFrame:
    """Adds `diagnoses` (in the original order) and `needs_code_review` to each claim."""
    codes = claims.select(key, F.posexplode("diagnosis_codes").alias("position", "icd9"))
    looked_up = codes.join(F.broadcast(crosswalk), "icd9", "left").select(
        key,
        "position",
        F.struct(
            "icd9",
            F.coalesce("kind", F.lit(UNKNOWN)).alias("kind"),
            F.coalesce("icd10", F.array().cast("array<string>")).alias("icd10"),
        ).alias("diagnosis"),
        F.coalesce("needs_review", F.lit(True)).alias("needs_review"),
    )
    per_claim = looked_up.groupBy(key).agg(
        F.transform(
            F.array_sort(F.collect_list(F.struct("position", "diagnosis"))), lambda x: x["diagnosis"]
        ).alias("diagnoses"),
        F.bool_or("needs_review").alias("needs_code_review"),
    )
    empty = F.array().cast("array<struct<icd9:string,kind:string,icd10:array<string>>>")
    return (
        claims.join(per_claim, key, "left")
        .withColumn("diagnoses", F.coalesce("diagnoses", empty))
        .withColumn("needs_code_review", F.coalesce("needs_code_review", F.lit(False)))
    )
