"""All streams together, in several waves, compared with the answer sheet."""

import datetime as dt
import json
import shutil

import pytest

from claimstream import fraud
from claimstream.pipeline import CLAIMS_TOPIC, MEMBERS_TOPIC, FileLog, Pipeline
from claimstream.simulate import Damage, built_in_world, damage, publish_to_files
from claimstream.verify import unplanted_alerts, verify
from conftest import claim_event, content


@pytest.fixture
def pipeline(spark, lake, tmp_path):
    for topic in (CLAIMS_TOPIC, MEMBERS_TOPIC):
        (tmp_path / "log" / topic).mkdir(parents=True)
    return Pipeline(spark, lake, FileLog(str(tmp_path / "log"), files_per_batch=10), tmp_path / "checkpoints")


def member_event(n=1, death=None, told="2008-01-10T09:00:00Z"):
    record = {
        "birth_date": "1935-02-03", "death_date": death, "sex": "F", "state_code": "05", "county_code": "120",
        "part_a_months": 12, "part_b_months": 12,
    }  # fmt: skip
    body = {
        "event_id": f"M1-{n}",
        "member_id": "M1",
        "effective_from": "2008-01-01",
        "recorded_at": told,
        "member": record,
    }
    return "M1", json.dumps(body)


def alerts(spark, lake):
    return {(r.rule, r.status) for r in lake.read(spark, "gold.fraud_alerts").collect()}


def test_waves_of_messy_events_end_up_right(spark, lake, pipeline):
    script = damage(built_in_world(900, seed=3), Damage(fraud_cases=8), seed=3)
    log, third = pipeline.log.root, len(script.events) // 3
    publish_to_files(log, MEMBERS_TOPIC, script.member_events, batches=2)
    for start in (0, third, 2 * third):
        end = None if start == 2 * third else start + third
        publish_to_files(log, CLAIMS_TOPIC, script.events[start:end], batches=2)
        pipeline.catch_up()
    fraud.nightly(spark, lake)
    checks = verify(spark, lake, script)
    assert [(c.name, c.expected, c.found) for c in checks if not c.ok] == []
    assert unplanted_alerts(spark, lake, script) == {}, "the built-in world has no other fraud"


def test_a_late_death_notice_raises_an_alert_and_a_retraction_closes_it(spark, lake, pipeline):
    log = pipeline.log.root
    publish_to_files(log, MEMBERS_TOPIC, [member_event()])
    publish_to_files(log, CLAIMS_TOPIC, [claim_event()])  # a visit on 10 March 2009
    pipeline.catch_up()
    assert alerts(spark, lake) == set()

    publish_to_files(log, MEMBERS_TOPIC, [member_event(2, death="2009-02-01", told="2009-06-01T09:00:00Z")])
    pipeline.catch_up()
    assert alerts(spark, lake) == {("AFTER_DEATH", "OPEN")}

    publish_to_files(log, MEMBERS_TOPIC, [member_event(3, told="2009-07-01T09:00:00Z")])
    pipeline.catch_up()
    assert alerts(spark, lake) == {("AFTER_DEATH", "RESOLVED")}


def test_cancelling_a_duplicate_closes_its_alert(spark, lake, pipeline):
    log = pipeline.log.root
    publish_to_files(log, MEMBERS_TOPIC, [member_event()])
    publish_to_files(log, CLAIMS_TOPIC, [claim_event("C00001"), claim_event("C00002")])
    pipeline.catch_up()
    assert alerts(spark, lake) == {("DUPLICATE_BILLING", "OPEN")}
    publish_to_files(log, CLAIMS_TOPIC, [claim_event("C00002", version=2, kind="VOID")])
    pipeline.catch_up()
    assert alerts(spark, lake) == {("DUPLICATE_BILLING", "RESOLVED")}
    detected = lake.read(spark, "gold.fraud_alerts").first()
    assert detected.resolved_at - detected.detected_at > dt.timedelta(0)


def test_a_claim_that_moves_leaves_nothing_behind(spark, lake, pipeline):
    log = pipeline.log.root
    publish_to_files(log, CLAIMS_TOPIC, [claim_event("C00001"), claim_event("C00002", provider_id="P2")])
    pipeline.catch_up()
    moved = claim_event("C00001", version=2, kind="ADJUST", provider_id="P2")
    publish_to_files(log, CLAIMS_TOPIC, [moved])
    pipeline.catch_up()
    totals = {
        r.provider_id: (r.claims, float(r.paid)) for r in lake.read(spark, "gold.provider_month").collect()
    }
    assert totals == {"P2": (2, 150.0)}


def test_losing_a_checkpoint_changes_nothing(spark, lake, pipeline, script):
    """Without its checkpoint a stream reads the whole log again. Every message is then stored
    already, from the same place in the log, and must neither be added twice nor called a repeat."""
    publish_to_files(pipeline.log.root, CLAIMS_TOPIC, script.events, batches=2)
    pipeline.catch_up()
    tables = ["silver.claims", "silver.claim_versions", "ops.quarantine", "gold.provider_month"]
    before = {name: content(spark, lake, name) for name in tables}
    shutil.rmtree(pipeline.checkpoints / "silver_claims")
    pipeline.catch_up()
    assert {name: content(spark, lake, name) for name in tables} == before
