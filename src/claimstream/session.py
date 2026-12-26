"""A local Spark session with Delta Lake and (optionally) the Kafka connector."""

from __future__ import annotations

import os
import re
import sys
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark import __version__ as spark_version
from pyspark.sql import SparkSession

PROJECT = Path(__file__).resolve().parents[2]
KAFKA_CONNECTOR = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{spark_version}"
SUPPORTED_JAVA = (21, 25, 17)
_PLACES = (
    "/opt/homebrew/opt/openjdk*/libexec/openjdk.jdk/Contents/Home",
    "/usr/local/opt/openjdk*/libexec/openjdk.jdk/Contents/Home",
    "/Library/Java/JavaVirtualMachines/*/Contents/Home",
    "/usr/lib/jvm/*",
)


def _java_version(home: Path) -> int:
    try:
        return int(re.search(r'JAVA_VERSION="(\d+)', (home / "release").read_text()).group(1))
    except (OSError, AttributeError):
        return 0


def find_java() -> Path:
    """The Java to run Spark with: `JAVA_HOME` if it fits, otherwise the best one installed."""
    named = [Path(os.environ[v]) for v in ("CLAIMSTREAM_JAVA_HOME", "JAVA_HOME") if os.environ.get(v)]
    installed = [home for pattern in _PLACES for home in Path("/").glob(pattern.lstrip("/"))]
    versions = [(home, _java_version(home)) for home in [*named, *installed]]
    for wanted in SUPPORTED_JAVA:
        for home, version in versions:
            if version == wanted:
                return home
    newer = [(version, home) for home, version in versions if version > max(SUPPORTED_JAVA)]
    if newer:
        version, home = max(newer)
        print(
            f"note: using Java {version}; Spark {spark_version} is tested with 17, 21 and 25", file=sys.stderr
        )
        return home
    raise SystemExit("Spark needs Java 17, 21 or 25. Install one, or point JAVA_HOME at it.")


# Two ways of working, chosen by measurement (see docs/performance.md).
PROFILES = {
    # Many tiny batches: planning costs more than computing, so plan once and shuffle little.
    "live": {
        "spark.sql.adaptive.enabled": "false",
        "spark.sql.shuffle.partitions": "2",
        "spark.databricks.delta.properties.defaults.enableDeletionVectors": "false",
    },
    # Millions of rows: let Spark adapt, and mark changed rows instead of rewriting their files.
    "bulk": {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.shuffle.partitions": "20",
        "spark.databricks.delta.properties.defaults.enableDeletionVectors": "true",
        # Compacting into one large file leaves a MERGE with one file to read, so one busy core.
        # 32 MB gives every core something to do and keeps a rewrite small.
        "spark.databricks.delta.optimize.maxFileSize": str(32 * 1024 * 1024),
    },
}


def get_spark(
    app: str = "claimstream",
    *,
    profile: str = "live",
    kafka: bool = False,
    memory: str = "4g",
    cores: str = "*",
    extra: dict[str, str] | None = None,
    messages: Path | None = None,
) -> SparkSession:
    """Local session. On Databricks the platform provides `spark`, and this is not called.
    What Spark itself writes to the screen goes to the file `messages`, if there is one."""
    os.environ["JAVA_HOME"] = str(find_java())
    settings = {
        "spark.driver.memory": memory,
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.warehouse.dir": str(PROJECT / ".cache" / "warehouse"),
        "spark.jars.ivy": str(PROJECT / ".cache" / "ivy"),
        "spark.ui.enabled": "false",
        "spark.ui.showConsoleProgress": "false",
        # Delta keeps its own table state as a small Spark job; the default of 50 is for a cluster.
        "spark.databricks.delta.snapshotPartitions": "2",
        # Tables record row-level changes, which the gold layer reads instead of rescanning.
        "spark.databricks.delta.properties.defaults.enableChangeDataFeed": "true",
        **PROFILES[profile],
        **(extra or {}),
    }
    builder = SparkSession.builder.master(f"local[{cores}]").appName(app)
    for key, value in settings.items():
        builder = builder.config(key, value)
    packages = [KAFKA_CONNECTOR] if kafka else []
    builder = configure_spark_with_delta_pip(builder, extra_packages=packages)
    with _first_start_alone(kafka), _errors_to(messages) if messages else nullcontext():
        spark = builder.getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
    return spark


@contextmanager
def _first_start_alone(kafka: bool) -> Iterator[None]:
    """The first start downloads Delta Lake. Several processes that do this at the same time take
    the files away from each other, so they wait until one of them has finished."""
    folder = PROJECT / ".cache" / "ivy"
    finished = folder / f"complete-{spark_version}{'-kafka' if kafka else ''}"
    if finished.exists() or os.name != "posix":
        yield
        return
    import fcntl

    folder.mkdir(parents=True, exist_ok=True)
    with (folder / "lock").open("w") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        yield
        finished.touch()


@contextmanager
def _errors_to(path: Path) -> Iterator[None]:
    """Programs started in here write their messages to a file, also after this block has ended."""
    path.parent.mkdir(parents=True, exist_ok=True)
    screen = os.dup(2)
    with path.open("w") as f:
        os.dup2(f.fileno(), 2)
        try:
            yield
        finally:
            os.dup2(screen, 2)
            os.close(screen)
