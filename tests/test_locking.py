"""Deterministic locking demos (experiments/locking.py). They pause real transactions at exact steps."""
import pytest

from afms.db import connect
from afms.integrity import row_counts
from afms.tx import CONSTRAINT, PRECHECK
from experiments.locking import format_demo, run_blocking_demo, run_deadlock_demo


@pytest.fixture(autouse=True)
def need_seed():
    with connect() as c:
        if c.execute("SELECT COUNT(*) FROM flight").fetchone()[0] == 0:
            pytest.skip("no seed data: run python scripts/generate_data.py --reset")


@pytest.fixture
def untouched():
    with connect() as c:
        before = row_counts(c)
    yield
    with connect() as c:
        assert row_counts(c) == before


@pytest.mark.parametrize("lock", ["seat", "flight"])
def test_lock_makes_the_second_transaction_wait_and_the_first_win(untouched, lock):
    rep = run_blocking_demo(lock, "READ COMMITTED")
    assert rep.passed and rep.extra["blocked"]
    assert rep.results["T1"].ok and not rep.results["T2"].ok
    assert rep.results["T2"].source == PRECHECK                  # READ COMMITTED re-reads after the wait
    assert any("WAITING for a lock" in line for line in rep.snapshot)
    assert any("granted" in line for line in rep.snapshot)


def test_under_repeatable_read_the_waiter_is_caught_by_the_constraint(untouched):
    rep = run_blocking_demo("seat", "REPEATABLE READ")
    assert rep.passed and rep.extra["blocked"]
    assert rep.results["T2"].source == CONSTRAINT                # stale snapshot missed T1's row


def test_without_a_lock_nothing_blocks(untouched):
    rep = run_blocking_demo("none", "READ COMMITTED")
    assert rep.passed and not rep.extra["blocked"]
    assert rep.results["T2"].ok and not rep.results["T1"].ok     # T2 ran to completion while T1 was paused


def test_reversed_lock_order_deadlocks_and_the_retry_succeeds(untouched):
    rep = run_deadlock_demo("reversed")
    assert rep.passed, [c for c in rep.checks if not c.passed]
    assert sum(r.reason == "DEADLOCK" for r in rep.results.values()) == 1
    assert any(k.endswith("retry") and r.ok for k, r in rep.results.items())
    assert rep.extra["detected_after_ms"] is not None
    assert any("Lock/advisory" in line for line in rep.snapshot)


def test_canonical_lock_order_cannot_deadlock(untouched):
    rep = run_deadlock_demo("canonical")
    assert rep.passed
    assert all(r.ok for r in rep.results.values())


def test_demo_output_is_readable(untouched):
    text = "\n".join(format_demo(run_blocking_demo("seat")))
    assert "Timeline" in text and "PostgreSQL's view" in text and "RESULT: as expected." in text


@pytest.mark.parametrize("call", [lambda: run_blocking_demo("table"), lambda: run_blocking_demo("seat", "SNAPSHOT"),
                                  lambda: run_deadlock_demo("sideways"), lambda: run_deadlock_demo("reversed", "SNAPSHOT")])
def test_bad_arguments_are_refused(call):
    with pytest.raises(ValueError):
        call()
