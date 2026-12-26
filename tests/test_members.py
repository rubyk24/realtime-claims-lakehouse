import datetime as dt
import random
from itertools import pairwise

from claimstream import members
from claimstream.members import END_OF_TIME, build_history

COLUMNS = """event_id STRING, member_id STRING, effective_from DATE, recorded_at TIMESTAMP, birth_date DATE,
  death_date DATE, sex STRING, state_code STRING, county_code STRING, part_a_months INT, part_b_months INT,
  source_topic STRING, source_partition INT, source_offset BIGINT, published_at TIMESTAMP"""
D = dt.date


def change(n, effective, told, state="01", death=None, member="M1", months=12):
    told = dt.datetime.combine(told, dt.time(9))
    return (f"{member}-{n}", member, effective, told, D(1940, 5, 1), death, "F", state, "010", months, months, "t", 0, n, told)  # fmt: skip


def periods(spark, changes):
    rows = build_history(spark.createDataFrame(changes, COLUMNS)).orderBy("member_id", "valid_from").collect()
    return [(r.valid_from, r.valid_to, r.state_code) for r in rows]


def test_a_late_change_lands_in_the_middle(spark):
    changes = [
        change(1, D(2008, 1, 1), D(2008, 1, 5), "01"),
        change(2, D(2010, 1, 1), D(2010, 1, 5), "03"),
        change(3, D(2009, 1, 1), D(2010, 6, 1), "02"),  # a move in 2009 that nobody reported until 2010
    ]
    assert periods(spark, changes) == [
        (D(2008, 1, 1), D(2009, 1, 1), "01"),
        (D(2009, 1, 1), D(2010, 1, 1), "02"),
        (D(2010, 1, 1), END_OF_TIME, "03"),
    ]


def test_two_periods_with_the_same_policy_become_one(spark):
    changes = [change(1, D(2008, 1, 1), D(2008, 1, 5)), change(2, D(2009, 1, 1), D(2009, 1, 5))]
    assert periods(spark, changes) == [(D(2008, 1, 1), END_OF_TIME, "01")]


def test_a_death_reported_by_mistake_is_undone(spark):
    changes = [
        change(1, D(2008, 1, 1), D(2008, 1, 5)),
        change(2, D(2008, 1, 1), D(2008, 6, 1), death=D(2008, 5, 1)),
    ]
    build = lambda rows: build_history(spark.createDataFrame(rows, COLUMNS)).first().death_date  # noqa: E731
    assert build(changes) == D(2008, 5, 1)
    assert build([*changes, change(3, D(2008, 1, 1), D(2008, 7, 1))]) is None


def test_what_we_know_now_and_what_we_knew_then(spark, lake):
    changes = [
        change(1, D(2008, 1, 1), D(2008, 1, 5), "01"),
        change(2, D(2008, 7, 1), D(2009, 2, 1), "02"),  # moved in July, told us in February
    ]
    rows = spark.createDataFrame(changes, COLUMNS)
    members.add_changes(spark, lake, rows)
    members.rebuild_history(spark, lake, rows)
    now = members.member_on(spark, lake, "M1", D(2008, 9, 1)).first()
    then = members.member_on(spark, lake, "M1", D(2008, 9, 1), known_at=dt.datetime(2008, 12, 31)).first()
    assert (now.state_code, then.state_code) == ("02", "01")


def _by_hand(changes, day):
    """The policy on a day, straight from the definition: the newest news about the latest
    period that had started."""
    started = [c for c in changes if c[2] <= day]
    if not started:
        return None
    latest = max(c[2] for c in started)
    return max((c for c in started if c[2] == latest), key=lambda c: (c[3], c[0]))[7]


def test_400_random_members_match_the_definition_on_every_day(spark):
    rng = random.Random(3)
    everyone = {}
    for m in range(400):
        name = f"M{m:03d}"
        everyone[name] = [
            change(
                n,
                D(2008, 1, 1) + dt.timedelta(days=30 * rng.randrange(0, 12)),
                D(2008, 1, 1) + dt.timedelta(days=rng.randrange(0, 700)),
                state=f"{rng.randrange(1, 4):02d}",
                member=name,
            )
            for n in range(rng.randrange(1, 9))
        ]
    shuffled = [c for changes in everyone.values() for c in changes]
    rng.shuffle(shuffled)
    history = {}
    for row in build_history(spark.createDataFrame(shuffled, COLUMNS)).collect():
        history.setdefault(row.member_id, []).append(row)

    for name, changes in everyone.items():
        rows = sorted(history[name], key=lambda r: r.valid_from)
        assert all(a.valid_to == b.valid_from for a, b in pairwise(rows)), "gap or overlap"
        assert rows[-1].valid_to == END_OF_TIME
        assert [r.is_current for r in rows] == [False] * (len(rows) - 1) + [True]
        for offset in range(0, 400, 10):
            day = D(2008, 1, 1) + dt.timedelta(days=offset)
            found = [r.state_code for r in rows if r.valid_from <= day < r.valid_to]
            assert (found[0] if found else None) == _by_hand(changes, day), (name, day)


def test_rebuilding_only_touches_what_changed(spark, lake):
    rows = spark.createDataFrame(
        [change(1, D(2008, 1, 1), D(2008, 1, 5), member=f"M{i}") for i in range(50)], COLUMNS
    )
    members.add_changes(spark, lake, rows)
    members.rebuild_history(spark, lake, rows)
    members.rebuild_history(spark, lake, rows)
    changes = spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", 0)
    feed = changes.load(str(lake.root / "silver/member_history"))
    assert feed.count() == 50
