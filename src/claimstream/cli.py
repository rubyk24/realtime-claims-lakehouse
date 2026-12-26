"""claimstream: try the lakehouse from the command line."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import pickle
import shutil
import sys
import threading
import time
from pathlib import Path

from . import codes, fetch, fraud, members, repair
from .fraud import alert_delays
from .pipeline import CLAIMS_TOPIC, MEMBERS_TOPIC, FileLog, KafkaLog, Pipeline
from .privacy import Policy
from .session import PROJECT, get_spark
from .simulate import Damage, built_in_world, cms_world, damage, publish_to_files, publish_to_kafka
from .simulate.log import create_topics
from .tables import SCHEMAS, Tables
from .verify import unplanted_alerts, verify

CMS = PROJECT / "data" / "cms"
EXCERPT = PROJECT / "tests" / "fixtures"


def _open_lake(args, *, kafka: bool = False):
    messages = Path(args.lake) / "spark.log"
    print(f"starting Spark, its own messages go to {messages}", file=sys.stderr)
    if not any((PROJECT / ".cache" / "ivy").glob("complete-*")):
        print("the first start downloads Delta Lake, about 150 MB", file=sys.stderr)
    spark = get_spark(kafka=kafka, messages=messages)
    tables = Tables(Path(args.lake) / "tables").create(spark)
    if tables.read(spark, "ref.icd9_to_icd10").isEmpty():
        full = fetch.code_maps(CMS)
        maps = full if full[0].exists() else (EXCERPT / "i9gem_excerpt.txt", EXCERPT / "i10gem_excerpt.txt")
        codes.load_crosswalk(spark, tables, *maps)
    return spark, tables


def _pipeline(args, spark, tables) -> Pipeline:
    log = KafkaLog(args.kafka) if args.kafka else FileLog(str(Path(args.lake) / "log"))
    return Pipeline(spark, tables, log, Path(args.lake) / "checkpoints")


def _world(args):
    if args.source == "cms":
        fetch.fetch(CMS)
        return cms_world(CMS, args.claims, args.seed)
    return built_in_world(args.claims, args.seed)


def _publish(args, topic: str, events, *, batches: int = 1, per_second: float | None = None) -> None:
    if args.kafka:
        publish_to_kafka(args.kafka, topic, events, per_second)
    else:
        publish_to_files(Path(args.lake) / "log", topic, events, batches)


def _report(spark, tables, script) -> bool:
    checks = verify(spark, tables, script)
    for c in checks:
        print(f"  {'ok  ' if c.ok else 'FAIL'} {c.name}: expected {c.expected:,}, found {c.found:,}")
    extra = unplanted_alerts(spark, tables, script)
    print(f"  other alerts, not planted by the simulator: {dict(extra) or 'none'}")
    return all(c.ok for c in checks)


def demo(args) -> int:
    """Makes a messy stream, runs every layer over it, and checks the result against the truth."""
    shutil.rmtree(args.lake, ignore_errors=True)
    Path(args.lake).mkdir(parents=True)
    script = damage(_world(args), Damage(), args.seed)
    print(f"{len(script.events):,} claim events and {len(script.member_events):,} member events, with "
          f"{script.repeats:,} repeats, {sum(script.refused.values()):,} broken events and "
          f"{len(script.planted) + len(script.withdrawn)} planted frauds")  # fmt: skip
    if args.kafka:
        create_topics(args.kafka, [CLAIMS_TOPIC, MEMBERS_TOPIC])
    _publish(args, MEMBERS_TOPIC, script.member_events)
    _publish(args, CLAIMS_TOPIC, script.events, batches=4)
    (Path(args.lake) / "answers.pickle").write_bytes(pickle.dumps(script))

    spark, tables = _open_lake(args, kafka=bool(args.kafka))
    began = time.monotonic()
    _pipeline(args, spark, tables).catch_up()
    fraud.nightly(spark, tables)
    print(f"all layers up to date after {time.monotonic() - began:.0f} seconds")
    return 0 if _report(spark, tables, script) else 1


def live(args) -> int:
    """Keeps every stream running while claims arrive, and measures how long alerts take."""
    from pyspark.sql import functions as F

    shutil.rmtree(args.lake, ignore_errors=True)
    Path(args.lake).mkdir(parents=True)
    script = damage(_world(args), Damage(fraud_cases=args.frauds), args.seed)
    (Path(args.lake) / "answers.pickle").write_bytes(pickle.dumps(script))
    create_topics(args.kafka, [CLAIMS_TOPIC, MEMBERS_TOPIC])
    past = int(len(script.events) * 0.5)
    _publish(args, MEMBERS_TOPIC, script.member_events)
    _publish(args, CLAIMS_TOPIC, script.events[:past])

    spark, tables = _open_lake(args, kafka=True)
    pipeline = _pipeline(args, spark, tables)
    pipeline.catch_up()
    fraud.nightly(spark, tables)
    went_live = dt.datetime.now(dt.UTC)
    (Path(args.lake) / "live.json").write_text(
        json.dumps({"since": went_live.isoformat(), "rate": args.rate})
    )
    streams = pipeline.run_forever()
    rest = script.events[past:]
    print(f"{past:,} events of history loaded; now {len(rest):,} live events at {args.rate:g} per second")
    sender = threading.Thread(
        target=_publish, args=(args, CLAIMS_TOPIC, rest), kwargs={"per_second": args.rate}
    )
    sender.start()
    sender.join()
    silver = tables.read(spark, "ops.batches").where("query = 'silver_claims'")
    while silver.agg(F.sum("rows_in")).first()[0] < len(script.events):
        time.sleep(1)
    time.sleep(8)
    broken = [q.name for q in streams if q.exception()]
    for q in streams:
        times = sorted(
            p["durationMs"]["triggerExecution"] / 1000 for p in q.recentProgress if p["numInputRows"]
        )
        if times:
            print(f"  {q.name}: {len(times)} batches, typically {times[len(times) // 2]:.1f} s")
    for q in streams:
        q.stop()
    # Measured before the nightly job, which looks at old claims again and is not part of the delay.
    delays = [r.s for r in alert_delays(tables.read(spark, "gold.fraud_alerts"), went_live).collect()]
    facts = {"rate": args.rate, "delays": [round(s, 1) for s in delays]}
    (Path(args.lake) / "live.json").write_text(json.dumps(facts))
    print(f"alerts raised live: {len(delays)}; seconds from Kafka to alert: median {delays[len(delays) // 2]:.1f}, "
          f"95% within {delays[int(len(delays) * 0.95)]:.1f}, slowest {delays[-1]:.1f}")  # fmt: skip
    if broken:
        print(f"streams that failed: {broken}")
    fraud.nightly(spark, tables)
    return 0 if _report(spark, tables, script) and not broken else 1


def report(args) -> int:
    """Writes one web page with the results of the last run."""
    from .report import write_report

    spark, tables = _open_lake(args)
    answers = Path(args.lake) / "answers.pickle"
    script = pickle.loads(answers.read_bytes()) if answers.exists() else None
    facts = Path(args.lake) / "live.json"
    write_report(spark, tables, args.out, script, json.loads(facts.read_text()) if facts.exists() else None)
    print(f"wrote {args.out}")
    return 0


def show(args) -> int:
    spark, tables = _open_lake(args)
    if args.what == "alerts":
        rows = (
            tables.read(spark, "gold.fraud_alerts")
            .where("status = 'OPEN'")
            .orderBy("amount_at_risk", ascending=False)
        )
        rows.select("rule", "severity", "amount_at_risk", "evidence").show(args.limit, truncate=130)
    elif args.what == "quarantine":
        rows = tables.read(spark, "ops.quarantine").where("status = 'OPEN'")
        rows.select("quarantine_id", "failed_rules", "value").show(args.limit, truncate=90)
    else:
        if args.what not in SCHEMAS:
            sys.exit(f"unknown table; choose from {', '.join(SCHEMAS)}")
        Policy.load().view(spark, tables, args.what, args.role, key=args.key).show(args.limit, truncate=40)
    return 0


def member(args) -> int:
    spark, tables = _open_lake(args)
    known = dt.datetime.combine(args.known, dt.time(23, 59)) if args.known else None
    members.member_on(spark, tables, args.id, args.on, known).drop("row_hash", "published_at").show(
        truncate=False
    )
    return 0


def fix(args) -> int:
    spark, tables = _open_lake(args)
    event = repair.repaired_event(spark, tables, args.id, json.loads(args.changes))
    _publish(args, CLAIMS_TOPIC, [event])
    _pipeline(args, spark, tables).catch_up()
    status = tables.read(spark, "ops.quarantine").where(f"quarantine_id = '{args.id}'").first().status
    print(f"sent again; quarantine status is now {status}")
    return 0 if status == "RELEASED" else 1


def main() -> None:
    parser = argparse.ArgumentParser(prog="claimstream", description=__doc__)
    parser.add_argument("--lake", default="lake", help="folder for tables, log and checkpoints")
    parser.add_argument(
        "--kafka", metavar="SERVERS", help="for example localhost:9092; without it, files stand in for Kafka"
    )
    commands = parser.add_subparsers(required=True)

    def command(name: str, run, help: str):
        sub = commands.add_parser(name, help=help)
        sub.set_defaults(run=run)
        return sub

    for name, run, claims in (("demo", demo, 5_000), ("live", live, 6_000)):
        sub = command(name, run, (run.__doc__ or "").splitlines()[0])
        sub.add_argument("--claims", type=int, default=claims)
        sub.add_argument("--source", choices=["builtin", "cms"], default="builtin")
        sub.add_argument("--seed", type=int, default=7)
        if name == "live":
            sub.add_argument("--rate", type=float, default=50, help="events per second")
            sub.add_argument("--frauds", type=int, default=40, help="planted cases per rule")
    sub = command("report", report, "write a web page with the results of the last run")
    sub.add_argument("--out", default="docs/index.html")
    sub = command("show", show, "alerts, quarantine, or any table as a role would see it")
    sub.add_argument("what")
    sub.add_argument("--as", dest="role", default="analyst")
    sub.add_argument("--key", help="token key (or set CLAIMSTREAM_TOKEN_KEY)")
    sub.add_argument("--limit", type=int, default=20)
    sub = command("member", member, "the policy in force on a date, as known now or on another date")
    sub.add_argument("id")
    sub.add_argument("--on", type=dt.date.fromisoformat, required=True)
    sub.add_argument("--known", type=dt.date.fromisoformat)
    sub = command("fix", fix, "correct a quarantined event and send it through again")
    sub.add_argument("id")
    sub.add_argument("changes", help='JSON to merge in, such as {"claim": {"paid_amount": 80}}')
    command("fetch", lambda _: fetch.fetch(CMS) or 0, "download the public CMS files")

    args = parser.parse_args()
    if args.run is live and not args.kafka:
        parser.error("live needs --kafka")
    sys.exit(args.run(args))


if __name__ == "__main__":
    main()
