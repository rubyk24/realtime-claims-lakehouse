"""The promise of the silver layer: whatever happens on the way, the result is the same."""

import random

import pytest

from claimstream import gold
from claimstream.claims import process_claims
from claimstream.simulate import Damage, built_in_world, damage
from claimstream.verify import verify
from conftest import LOG, claim_event, content, copy_of


def current(spark, lake):
    rows = lake.read(spark, "silver.claims").collect()
    return {r.claim_id: (r.claim_version, r.status, float(r.paid_amount)) for r in rows}


def test_the_highest_version_wins_whatever_the_order(spark, lake, claims_contract, as_batch):
    late_original = [claim_event(version=2, kind="ADJUST", paid_amount=90.0), claim_event(version=1)]
    process_claims(spark, lake, claims_contract, as_batch(late_original[:1]), 0)
    process_claims(spark, lake, claims_contract, as_batch(late_original[1:], first_offset=1), 1)
    assert current(spark, lake) == {"C00001": (2, "ACTIVE", 90.0)}
    assert lake.read(spark, "silver.claim_versions").count() == 2


def test_a_cancelled_claim_stays_visible_but_does_not_count(spark, lake, claims_contract, as_batch):
    batch = as_batch([claim_event(), claim_event(version=2, kind="VOID")])
    process_claims(spark, lake, claims_contract, batch, 0)
    assert current(spark, lake) == {"C00001": (2, "VOID", 75.0)}
    gold.refresh_provider_month(spark, lake, lake.read(spark, "silver.claims"))
    assert lake.read(spark, "gold.provider_month").count() == 0


def test_same_version_with_other_content_is_held_back(spark, lake, claims_contract, as_batch):
    process_claims(spark, lake, claims_contract, as_batch([claim_event()]), 0)
    process_claims(
        spark, lake, claims_contract, as_batch([claim_event(paid_amount=999.0)], first_offset=1), 1
    )
    assert current(spark, lake) == {"C00001": (1, "ACTIVE", 75.0)}
    assert lake.read(spark, "ops.quarantine").first().failed_rules == ["claim_version.conflict"]


def test_repeats_are_counted_and_ignored(spark, lake, claims_contract, as_batch):
    process_claims(spark, lake, claims_contract, as_batch([claim_event()] * 3), 0)
    process_claims(spark, lake, claims_contract, as_batch([claim_event()], first_offset=3), 1)
    log = lake.read(spark, "ops.batches").orderBy("batch_id").select("accepted", "redelivered").collect()
    assert [tuple(r) for r in log] == [(1, 2), (0, 1)]


def test_a_correction_that_changes_month_empties_the_old_one(spark, lake, claims_contract, as_batch):
    process_claims(spark, lake, claims_contract, as_batch([claim_event()]), 0)
    gold.refresh_provider_month(spark, lake, lake.read(spark, "silver.claims"))
    moved = claim_event(version=2, kind="ADJUST", service_from="2009-04-01", service_to="2009-04-01")
    process_claims(spark, lake, claims_contract, as_batch([moved], first_offset=1), 1)
    feed = spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", 2)
    gold.refresh_provider_month(spark, lake, feed.load(str(lake.root / "silver/claims")))
    months = [str(r.service_month) for r in lake.read(spark, "gold.provider_month").collect()]
    assert months == ["2009-04-01"]


@pytest.mark.parametrize("seed", [1, 2])
def test_any_order_in_any_batches_gives_the_same_claims(
    spark, lake, empty_lake, tmp_path, claims_contract, as_batch, seed
):
    # Which of two conflicting versions came first does depend on order, so those are left out.
    calm = damage(built_in_world(120, seed=5), Damage(0.1, 0.15, 0.08, 0.08, 0.06, 0, fraud_cases=2), seed=5)
    process_claims(spark, lake, claims_contract, as_batch(calm.events), 0)
    rng = random.Random(seed)
    mixed = rng.sample(calm.events, len(calm.events))
    other = copy_of(empty_lake, tmp_path / "mixed")
    cuts = sorted(rng.sample(range(1, len(mixed)), 2))
    for n, (a, b) in enumerate(zip([0, *cuts], [*cuts, len(mixed)], strict=True)):
        process_claims(spark, other, claims_contract, as_batch(mixed[a:b], first_offset=a), n)
    for name in ("silver.claims", "silver.claim_versions"):
        assert content(spark, other, name, LOG) == content(spark, lake, name, LOG)


def test_matches_the_plain_python_answer_sheet(spark, lake, claims_contract, as_batch, script):
    process_claims(spark, lake, claims_contract, as_batch(script.events), 0)
    gold.refresh_provider_month(spark, lake, lake.read(spark, "silver.claims"))
    checks = verify(spark, lake, script)[:4]
    assert [c.name for c in checks if not c.ok] == []
