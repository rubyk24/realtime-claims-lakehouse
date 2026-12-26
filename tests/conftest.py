from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from claimstream import codes
from claimstream.contracts import Contract
from claimstream.pipeline import CLAIMS_TOPIC, CONTRACTS, LOG_SCHEMA
from claimstream.session import get_spark
from claimstream.simulate import Damage, built_in_world, damage
from claimstream.tables import Tables

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture(scope="session")
def spark():
    session = get_spark("tests", memory="2g", cores="4")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def empty_lake(spark, tmp_path_factory):
    tables = Tables(tmp_path_factory.mktemp("empty") / "lake").create(spark)
    codes.load_crosswalk(spark, tables, FIXTURES / "i9gem_excerpt.txt", FIXTURES / "i10gem_excerpt.txt")
    return tables


def copy_of(lake: Tables, folder: Path) -> Tables:
    """A Delta table is a folder, so a prepared lake can be copied instead of built again."""
    shutil.copytree(lake.root, folder)
    return Tables(folder)


@pytest.fixture
def lake(empty_lake, tmp_path):
    """Empty tables with a small real code map."""
    return copy_of(empty_lake, tmp_path / "lake")


@pytest.fixture(scope="session")
def claims_contract():
    return Contract.load(CONTRACTS / "claims.yml")


@pytest.fixture(scope="session")
def as_batch(spark):
    """Turns (key, JSON) pairs into what the silver step receives from bronze."""

    def build(events, first_offset: int = 0, topic: str = CLAIMS_TOPIC):
        rows = [(k, v, topic, 0, first_offset + i, None) for i, (k, v) in enumerate(events)]
        return spark.createDataFrame(rows, LOG_SCHEMA).selectExpr(
            "value", "topic AS source_topic", "partition AS source_partition", "offset AS source_offset",
            "timestamp '2026-01-01' + make_interval(0, 0, 0, 0, 0, 0, offset) AS published_at",
        )  # fmt: skip

    return build


def claim_event(claim_id="C00001", version=1, kind="SUBMIT", **claim) -> tuple[str, str]:
    body = {
        "claim_type": "OUTPATIENT", "member_id": "M1", "provider_id": "P1",
        "service_from": "2009-03-10", "service_to": "2009-03-10", "service_group": "99213",
        "paid_amount": 75.0, "diagnosis_codes": ["25000"], "procedure_codes": ["99213"],
    } | claim  # fmt: skip
    event = {
        "event_id": f"{claim_id}-v{version}", "event_type": kind, "claim_id": claim_id,
        "claim_version": version, "event_time": "2010-12-01T08:00:00Z", "claim": body,
    }  # fmt: skip
    return claim_id, json.dumps(event)


# Clock times differ between two runs; everything else must not.
NOT_CONTENT = {"published_at", "quarantined_at", "started_at", "finished_at", "newest_event_at"}
LOG = {"source_topic", "source_partition", "source_offset"}


def content(spark, lake, name, ignore=frozenset()):
    rows = lake.read(spark, name).drop(*NOT_CONTENT, *ignore)
    return sorted(json.dumps(r.asDict(recursive=True), default=str, sort_keys=True) for r in rows.collect())


@pytest.fixture(scope="session")
def script():
    how = Damage(0.1, 0.15, 0.08, 0.08, 0.06, 0.03, fraud_cases=2)
    return damage(built_in_world(120, seed=5), how, seed=5)
