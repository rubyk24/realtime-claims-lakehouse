"""Publishes a script to Kafka, or to files that look exactly like Kafka to the pipeline."""

from __future__ import annotations

import datetime as dt
import json
import time
import zlib
from collections import defaultdict
from collections.abc import Iterable, Sequence
from pathlib import Path

PARTITIONS = 3


def publish_to_files(
    root: str | Path, topic: str, events: Sequence[tuple[str, str]], batches: int = 1
) -> None:
    folder = Path(root) / topic
    folder.mkdir(parents=True, exist_ok=True)
    already = sorted(folder.glob("*.json"))
    offsets: dict[int, int] = defaultdict(int)
    for file in already:
        for line in file.read_text().splitlines():
            offsets[json.loads(line)["partition"]] += 1
    size = max(1, -(-len(events) // batches))
    for start in range(0, len(events), size):
        now = dt.datetime.now(dt.UTC).isoformat()
        lines = []
        for key, value in events[start : start + size]:
            partition = zlib.crc32(key.encode()) % PARTITIONS
            row = {
                "key": key, "value": value, "topic": topic, "partition": partition,
                "offset": offsets[partition], "timestamp": now,
            }  # fmt: skip
            offsets[partition] += 1
            lines.append(json.dumps(row))
        name = f"{len(already) + start // size:06d}.json"
        # Written under a hidden name first: Spark must never see half a file.
        hidden = folder / f".{name}"
        hidden.write_text("\n".join(lines) + "\n")
        hidden.rename(folder / name)


def create_topics(servers: str, topics: Iterable[str], partitions: int = PARTITIONS) -> None:
    from confluent_kafka import KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": servers})
    for topic, done in admin.create_topics([NewTopic(t, partitions, 1) for t in topics]).items():
        try:
            done.result()
        except KafkaException as error:
            if "already exists" not in str(error):
                raise RuntimeError(f"could not create {topic}: {error}") from error


def publish_to_kafka(
    servers: str, topic: str, events: Sequence[tuple[str, str]], per_second: float | None = None
) -> None:
    """Keyed by claim, so all versions of one claim stay in one partition and in order."""
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": servers, "enable.idempotence": True, "linger.ms": 5})
    failures: list[str] = []

    def delivered(error, _message) -> None:
        if error:
            failures.append(str(error))

    began = time.monotonic()
    for i, (key, value) in enumerate(events):
        if per_second:
            wait = began + i / per_second - time.monotonic()
            if wait > 0:
                producer.poll(0)
                time.sleep(wait)
        while True:
            try:
                producer.produce(topic, key=key, value=value, on_delivery=delivered)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
    producer.flush()
    if failures:
        raise RuntimeError(f"{len(failures)} events were not delivered: {failures[0]}")
