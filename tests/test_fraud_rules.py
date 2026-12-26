"""Every rule at its edges: what must raise an alert, and the nearest thing that must not."""

import datetime as dt

import pytest

from claimstream.fraud import find_alerts, load_rules

D = dt.date
NOW = dt.datetime(2026, 1, 1)
CLAIMS = """claim_id STRING, claim_type STRING, member_id STRING, provider_id STRING, service_from DATE,
  service_to DATE, service_group STRING, paid_amount DECIMAL(12,2), procedure_key STRING, published_at TIMESTAMP"""
HISTORY = """member_id STRING, valid_from DATE, valid_to DATE, is_current BOOLEAN, death_date DATE,
  part_a_months INT, part_b_months INT, published_at TIMESTAMP"""
PEERS = "claim_type STRING, service_group STRING, peers BIGINT, median_log DOUBLE, spread DOUBLE, median_paid DECIMAL(12,2)"


def claim(
    id, day=D(2009, 3, 10), until=None, kind="OUTPATIENT", provider="P1", paid="75.00", procedures="99213"
):
    from decimal import Decimal

    return (id, kind, "M1", provider, day, until or day, "99213", Decimal(paid), procedures, NOW)


def person(start=D(2008, 1, 1), end=D(9999, 12, 31), death=None, months=12):
    return ("M1", start, end, end.year == 9999, death, months, months, NOW)


STAY = claim("BED", D(2009, 3, 5), D(2009, 3, 12), "INPATIENT", "HOSPITAL", procedures="")
CASES = {
    "DUPLICATE_BILLING": {
        "same service, two claim numbers": ([claim("A"), claim("B")], [person()], [["A", "B"]]),
        "another day is another visit": ([claim("A"), claim("B", D(2009, 3, 11))], [person()], []),
        "another provider may repeat a test": ([claim("A"), claim("B", provider="P2")], [person()], []),
        "claims without procedures say nothing": ([claim("A", procedures=""), claim("B", procedures="")], [person()], []),
    },
    "INPATIENT_ELSEWHERE": {
        "visit in the middle of a stay": ([STAY, claim("A")], [person()], [["A", "BED"]]),
        "on the day of admission": ([STAY, claim("A", D(2009, 3, 5))], [person()], []),
        "on the day of discharge": ([STAY, claim("A", D(2009, 3, 12))], [person()], []),
        "in the same hospital": ([STAY, claim("A", provider="HOSPITAL")], [person()], []),
        "a doctor visiting the ward": ([STAY, claim("A", kind="PROFESSIONAL")], [person()], []),
    },
    "AFTER_DEATH": {
        "the day after": ([claim("A")], [person(death=D(2009, 3, 9))], [["A"]]),
        "the same day": ([claim("A")], [person(death=D(2009, 3, 10))], []),
    },
    "NO_COVERAGE": {
        "no cover that year": ([claim("A")], [person(months=0)], [["A"]]),
        "covered then, not today": (
            [claim("A")], [person(end=D(2010, 1, 1)), person(start=D(2010, 1, 1), months=0)], [],
        ),
        "covered today, not then": (
            [claim("A")], [person(end=D(2010, 1, 1), months=0), person(start=D(2010, 1, 1))], [["A"]],
        ),
        "nothing was paid": ([claim("A", paid="0.00")], [person(months=0)], []),
    },
    "COST_OUTLIER": {
        "sixty times the usual price": ([claim("A", paid="4500.00")], [person()], [["A"]]),
        "four times the usual price": ([claim("A", paid="300.00")], [person()], []),
    },
}  # fmt: skip


def test_every_rule_has_cases():
    assert {rule.id for rule in load_rules()} == set(CASES)


@pytest.mark.parametrize("rule, name", [(r, n) for r, cases in CASES.items() for n in cases])
def test_rule(spark, rule, name):
    claims, history, expected = CASES[rule][name]
    from decimal import Decimal

    peers = [("OUTPATIENT", "99213", 500, 4.33, 0.2, Decimal("75.00"))]
    alerts = find_alerts(
        spark,
        spark.createDataFrame(claims, CLAIMS),
        spark.createDataFrame(history, HISTORY),
        spark.createDataFrame(peers, PEERS),
    ).where(f"rule = '{rule}'")
    assert sorted(r.claim_ids for r in alerts.collect()) == expected
