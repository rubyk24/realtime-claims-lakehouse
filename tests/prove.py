"""Do the tests really protect anything? Removes one safeguard at a time from a copy of the code
and checks that the test written for it fails.

    uv run python tests/prove.py
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class Sabotage:
    what: str
    file: str
    old: str
    new: str
    test: str


SABOTAGES = [
    Sabotage(
        "Treat a version stored just before a crash as a repeat",
        "claims.py", 'F.col("_stored_hash").isNotNull() & ~same_message', 'F.col("_stored_hash").isNotNull()',
        "tests/test_crash.py",
    ),
    Sabotage(
        "Append versions without checking what is already stored",
        "claims.py", 'new.where("_stored_hash IS NULL")', "new",
        "tests/test_pipeline.py::test_losing_a_checkpoint_changes_nothing",
    ),
    Sabotage(
        "Let an older version replace a newer one",
        "claims.py", 'when_matched="s.claim_version > t.claim_version"', 'when_matched="true"',
        "tests/test_claims.py::test_the_highest_version_wins_whatever_the_order",
    ),
    Sabotage(
        "Forget the group a corrected claim has left",
        "pipeline.py", "gold.refresh_provider_month(batch.sparkSession, self.tables, batch)",
        "gold.refresh_provider_month(batch.sparkSession, self.tables, batch.where(\"_change_type <> 'update_preimage'\"))",
        "tests/test_pipeline.py::test_a_claim_that_moves_leaves_nothing_behind",
    ),
    Sabotage(
        "Never close an alert",
        "fraud.py", "WHEN MATCHED AND s._outdated THEN", "WHEN MATCHED AND s._outdated AND false THEN",
        "tests/test_pipeline.py::test_cancelling_a_duplicate_closes_its_alert",
    ),
    Sabotage(
        "Look for fraud only when a claim arrives, not when a member's record changes",
        "pipeline.py", "changed[0].union(changed[1])", "changed[0]",
        "tests/test_pipeline.py::test_a_late_death_notice_raises_an_alert_and_a_retraction_closes_it",
    ),
    Sabotage(
        "Check cover against today's policy instead of the policy on the day",
        "rules/no_coverage.sql", "c.service_from >= h.valid_from AND c.service_from < h.valid_to", "h.is_current",
        "tests/test_fraud_rules.py",
    ),
    Sabotage(
        "Use the first news about a period instead of the latest",
        "members.py", 'newest_first = [F.col("recorded_at").desc()', 'newest_first = [F.col("recorded_at").asc()',
        "tests/test_members.py::test_400_random_members_match_the_definition_on_every_day",
    ),
    Sabotage(
        "Replace the keyed token by a plain hash",
        "privacy.py", "message = F.unhex(F.sha2(F.concat(inner, ", "message = F.unhex(F.sha2(F.concat(F.lit(bytearray()), ",
        "tests/test_codes_and_privacy.py::test_tokens_are_real_hmac",
    ),
]  # fmt: skip


def passes(sabotage: Sabotage | None, tests: list[str]) -> bool:
    """Do these tests pass on a copy of the code, with this safeguard removed?"""
    with tempfile.TemporaryDirectory() as folder:
        copy = Path(folder)
        shutil.copytree(PROJECT / "src", copy / "src")
        for name in ("contracts", "tests", ".cache"):
            (copy / name).symlink_to(PROJECT / name)
        if sabotage:
            target = copy / "src" / "claimstream" / sabotage.file
            text = target.read_text()
            if text.count(sabotage.old) != 1:
                raise SystemExit(f"cannot apply: {sabotage.what}")
            target.write_text(text.replace(sabotage.old, sabotage.new))
        run = subprocess.run(
            [sys.executable, "-m", "pytest", "-x", "-q", "-p", "no:cacheprovider", *tests],
            cwd=copy, env=os.environ | {"PYTHONPATH": str(copy / "src")}, capture_output=True, text=True,
        )  # fmt: skip
        if run.returncode not in (0, 1):
            raise SystemExit(f"pytest could not run\n{run.stdout[-800:]}")
        return run.returncode == 0


def main() -> None:
    chosen = [s for s in SABOTAGES if not sys.argv[1:] or any(word in s.what for word in sys.argv[1:])]
    (PROJECT / ".cache").mkdir(exist_ok=True)
    with ThreadPoolExecutor(int(os.environ.get("PROVE_WORKERS", "3"))) as pool:
        # A test that fails for another reason would look like a test that noticed something.
        untouched = pool.submit(passes, None, sorted({s.test for s in chosen}))
        results = list(pool.map(lambda s: passes(s, [s.test]), chosen))
    if not untouched.result():
        raise SystemExit("The tests fail even without sabotage, so this says nothing.")
    for sabotage, survived in zip(chosen, results, strict=True):
        print(f"{'NOT NOTICED' if survived else 'noticed    '}  {sabotage.what}")
    sys.exit(any(results))


if __name__ == "__main__":
    main()
