import hashlib
import hmac

import pytest
from pyspark.sql import functions as F

from claimstream import codes, repair
from claimstream.claims import process_claims
from claimstream.privacy import Policy, token
from conftest import claim_event


def test_a_code_map_says_how_far_it_can_be_trusted(spark, lake):
    rows = {r.icd9: (r.kind, r.icd10) for r in lake.read(spark, "ref.icd9_to_icd10").collect()}
    assert rows["5990"] == (codes.EXACT, ["N390"])  # urinary tract infection: one identical code
    assert rows["25000"] == (codes.CLOSE, ["E119"])  # diabetes: one code, close in meaning
    assert rows["2724"][0] == codes.SEVERAL  # high cholesterol: a person must choose


def test_the_reverse_map_narrows_several_candidates(spark):
    columns = "source STRING, target STRING, approximate BOOLEAN, no_map BOOLEAN, combination BOOLEAN"
    forward = [
        ("111", "A1", True, False, False),
        ("111", "A2", True, False, False),
        ("222", "NoDx", True, True, False),
    ]
    backward = [("A1", "111", True, False, False), ("A2", "999", True, False, False)]
    rows = codes.build_crosswalk(
        spark.createDataFrame(forward, columns), spark.createDataFrame(backward, columns)
    )
    found = {r.icd9: (r.kind, r.icd10, r.needs_review) for r in rows.collect()}
    assert found == {"111": (codes.NARROWED, ["A1"], False), "222": (codes.NO_MATCH, [], True)}


def test_diagnoses_keep_their_order_and_unknown_codes_are_flagged(spark, lake, claims_contract, as_batch):
    batch = as_batch([claim_event(diagnosis_codes=["5990", "ZZZ", "25000"])])
    process_claims(spark, lake, claims_contract, batch, 0)
    row = lake.read(spark, "silver.claims").first()
    assert [(d.icd9, d.kind) for d in row.diagnoses] == [
        ("5990", codes.EXACT), ("ZZZ", codes.UNKNOWN), ("25000", codes.CLOSE),
    ]  # fmt: skip
    assert row.needs_code_review


@pytest.mark.parametrize("key", [b"short", b"k" * 64, b"longer than one block " * 5])
def test_tokens_are_real_hmac(spark, key):
    values = ["M000001", "", "Zoë"]
    rows = spark.createDataFrame([(v,) for v in values], "v STRING").select(token(F.col("v"), key)).collect()
    assert [r[0] for r in rows] == [hmac.new(key, v.encode(), hashlib.sha256).hexdigest() for v in values]


def test_each_role_sees_only_what_it_needs(spark, lake, claims_contract, as_batch):
    process_claims(spark, lake, claims_contract, as_batch([claim_event()]), 0)
    policy = Policy.load()
    see = lambda role: policy.view(spark, lake, "silver.claims", role, key="k").first()  # noqa: E731
    analyst, investigator, officer = see("analyst"), see("investigator"), see("privacy_officer")
    assert officer.member_id == "M1"
    assert analyst.member_id == investigator.member_id != "M1"
    assert (analyst.service_from, analyst.event_id) == (2009, None)
    assert str(investigator.service_from) == "2009-03-10"
    with pytest.raises(PermissionError):
        see("intern")


def test_small_groups_are_not_shown_to_analysts(spark, lake):
    spark.sql(f"""INSERT INTO {lake["gold.provider_month"]} VALUES
        ('BIG', 'OUTPATIENT', date'2009-01-01', 40, 11, 100.00), ('TINY', 'OUTPATIENT', date'2009-01-01', 40, 10, 100.00)""")
    seen = {
        r.provider_id: (r.shown, r.claims)
        for r in Policy.load().view(spark, lake, "gold.provider_month", "analyst").collect()
    }
    assert seen == {"BIG": (True, 40), "TINY": (False, None)}


def test_a_repaired_event_goes_through_the_front_door(spark, lake, claims_contract, as_batch):
    process_claims(spark, lake, claims_contract, as_batch([claim_event(paid_amount=-5)]), 0)
    held = lake.read(spark, "ops.quarantine").first()
    fixed = repair.repaired_event(spark, lake, held.quarantine_id, {"claim": {"paid_amount": 5}})
    process_claims(spark, lake, claims_contract, as_batch([fixed], first_offset=1), 1)
    claim = lake.read(spark, "silver.claims").first()
    after = lake.read(spark, "ops.quarantine").first()
    assert (float(claim.paid_amount), after.status, after.released_by) == (5.0, "RELEASED", claim.event_id)
