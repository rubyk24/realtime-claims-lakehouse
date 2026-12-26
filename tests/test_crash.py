from claimstream.claims import process_claims
from claimstream.tables import Tables
from conftest import content, copy_of


class Crash(Exception):
    pass


def test_a_crash_at_any_write_loses_nothing(
    spark, lake, tmp_path, claims_contract, as_batch, script, monkeypatch
):
    """Kills the batch before its 1st, 2nd, 3rd ... write, runs it again, and compares every table
    with a run that was never interrupted."""
    tables = ["silver.claims", "silver.claim_versions", "ops.quarantine", "ops.batches"]
    half = len(script.events) // 2
    process_claims(spark, lake, claims_contract, as_batch(script.events[:half]), 0)
    second = as_batch(script.events[half:], first_offset=half).persist()

    calm = copy_of(lake, tmp_path / "calm")
    process_claims(spark, calm, claims_contract, second, 1)
    expected = {name: content(spark, calm, name) for name in tables}

    real, crashes = {name: getattr(Tables, name) for name in ("upsert", "append_once")}, 0
    for fatal in range(1, 10):
        broken, writes = copy_of(lake, tmp_path / f"crash{fatal}"), 0

        def fragile(write, fatal=fatal):
            def run(*args, **kwargs):
                nonlocal writes
                writes += 1
                if writes == fatal:
                    raise Crash
                return write(*args, **kwargs)

            return run

        for name, write in real.items():
            monkeypatch.setattr(Tables, name, fragile(write))
        try:
            process_claims(spark, broken, claims_contract, second, 1)
            break  # the batch has no further write to crash at
        except Crash:
            crashes += 1
        finally:
            for name, write in real.items():
                monkeypatch.setattr(Tables, name, write)
        process_claims(spark, broken, claims_contract, second, 1)
        for name in tables:
            assert content(spark, broken, name) == expected[name], f"{name} after a crash at write {fatal}"
    assert crashes == 4
