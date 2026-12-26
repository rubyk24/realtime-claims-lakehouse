import json

import pytest

from conftest import claim_event

GOOD = json.loads(claim_event()[1])


def changed(path: str, value) -> str:
    event = json.loads(json.dumps(GOOD))
    *parents, leaf = path.split(".")
    node = event
    for parent in parents:
        node = node[parent]
    if value is KeyError:
        del node[leaf]
    else:
        node[leaf] = value
    return json.dumps(event)


CASES = {
    "a good event": (json.dumps(GOOD), []),
    "cut off in the middle": (json.dumps(GOOD)[:60], ["payload.unreadable"]),
    "not JSON at all": ("hello", ["payload.unreadable"]),
    "empty message": (None, ["payload.unreadable"]),
    "missing field": (changed("claim.member_id", KeyError), ["member_id.required"]),
    "only spaces": (changed("claim.member_id", "   "), ["member_id.required"]),
    "letter O in an amount": (changed("claim.paid_amount", "12O.50"), ["paid_amount.type"]),
    "negative amount": (changed("claim.paid_amount", -0.01), ["paid_amount.min"]),
    "zero is allowed": (changed("claim.paid_amount", 0), []),
    "a date that does not exist": (changed("claim.service_from", "2009-02-30"), ["service_from.type"]),
    "ends before it starts": (changed("claim.service_to", "2009-03-09"), ["service_dates_in_order"]),
    "recorded before it happened": (
        changed("event_time", "2009-03-09T23:59:59Z"),
        ["recorded_after_service"],
    ),
    "unknown kind of claim": (changed("claim.claim_type", "DENTAL"), ["claim_type.one_of"]),
    "version zero": (changed("claim_version", 0), ["claim_version.min"]),
}


@pytest.fixture(scope="module")
def results(spark, claims_contract):
    rows = [(name, text) for name, (text, _) in CASES.items()]
    checked = claims_contract.check(spark.createDataFrame(rows, "name STRING, value STRING"))
    return {r.name: r for r in checked.collect()}


@pytest.mark.parametrize("name", CASES)
def test_reports_exactly_what_is_wrong(results, name):
    assert results[name].failed_rules == CASES[name][1]


def test_every_problem_is_listed_not_just_the_first(spark, claims_contract):
    event = json.loads(changed("claim.paid_amount", "much"))
    event["claim"]["claim_type"] = "DENTAL"
    del event["claim_id"]
    row = claims_contract.check(spark.createDataFrame([(json.dumps(event),)], "value STRING")).first()
    assert set(row.failed_rules) == {"paid_amount.type", "claim_type.one_of", "claim_id.required"}


def test_a_warning_lets_the_event_through(spark, claims_contract):
    row = claims_contract.check(
        spark.createDataFrame([(changed("claim.diagnosis_codes", []),)], "value STRING")
    ).first()
    assert (row.failed_rules, row.warnings) == ([], ["has_a_diagnosis"])
