"""Fixing an event that was held back, and sending it through the front door again.

Nothing is edited in silver by hand. The repaired event is published like any other, so it is
checked, stored and traced the same way, and its quarantine row is released when it arrives.
"""

from __future__ import annotations

import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .claims import FIX_PREFIX
from .tables import Tables


def _merge(original: dict, changes: dict) -> dict:
    merged = dict(original)
    for key, value in changes.items():
        both = isinstance(value, dict) and isinstance(merged.get(key), dict)
        merged[key] = _merge(merged[key], value) if both else value
    return merged


def repaired_event(spark: SparkSession, tables: Tables, quarantine_id: str, changes: dict) -> tuple[str, str]:
    """(key, JSON) of the corrected event, ready to publish."""
    row = (
        tables.read(spark, "ops.quarantine")
        .where((F.col("quarantine_id") == quarantine_id) & (F.col("status") == "OPEN"))
        .first()
    )
    if row is None:
        raise LookupError(f"nothing open in quarantine with id {quarantine_id}")
    try:
        original = json.loads(row.value)
    except (TypeError, json.JSONDecodeError):
        original = {}  # the text was cut off, so `changes` must hold the whole event
    event = _merge(original, changes) | {"event_id": f"{FIX_PREFIX}{quarantine_id}"}
    return str(event.get("claim_id", "?")), json.dumps(event)
