"""Concurrency experiments (experiments/concurrency.py). They run real races against the seeded
dataset and must leave it exactly as they found it."""
import pytest

from afms.db import ISOLATION_LEVELS, connect
from afms.integrity import row_counts
from experiments.concurrency import SCENARIOS, run_experiment, run_once, summarize

ISOLATIONS = list(ISOLATION_LEVELS)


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
        assert row_counts(c) == before, "the experiment left rows behind"


@pytest.mark.parametrize("isolation", ISOLATIONS)
@pytest.mark.parametrize("scenario", ["seat", "slot"])
def test_constraint_protected_races_have_exactly_one_winner_at_every_isolation_level(untouched, scenario, isolation):
    rep = run_once(scenario, 6, isolation, "none", seed=11)
    assert rep.committed == 1
    assert rep.violations == {}
    assert all(c.passed for c in rep.checks), [c for c in rep.checks if not c.passed]


@pytest.mark.parametrize("lock", ["seat", "flight"])
def test_seat_race_with_explicit_locks(untouched, lock):
    rep = run_once("seat", 6, "READ COMMITTED", lock, seed=12)
    assert rep.passed and rep.committed == 1


@pytest.mark.parametrize("isolation,lock", [("READ COMMITTED", "aircraft"), ("READ COMMITTED", "both"), ("SERIALIZABLE", "none"), ("SERIALIZABLE", "aircraft")])
def test_unconstrained_aircraft_rule_holds_when_protected(untouched, isolation, lock):
    rep = run_once("aircraft", 5, isolation, lock, seed=13)
    assert rep.committed == 1 and rep.passed


def test_unconstrained_aircraft_rule_is_reported_honestly_and_cleaned_up(untouched):
    """Unprotected combination: no assertion that it breaks (timing), but the report must agree with
    the integrity view either way, and cleanup must work even when the data was corrupted."""
    rep = run_once("aircraft", 5, "READ COMMITTED", "none", seed=14)
    assert (rep.committed > 1) == bool(rep.violations)
    assert (rep.committed > 1) == (not rep.passed)
    restored = next(c for c in rep.checks if c.name.startswith("database restored"))
    assert restored.passed


def test_same_seed_gives_the_same_scenario(untouched):
    a = run_once("seat", 3, "READ COMMITTED", "none", seed=5)
    b = run_once("seat", 3, "READ COMMITTED", "none", seed=5)
    c = run_once("seat", 3, "READ COMMITTED", "none", seed=6)
    assert a.setup_lines == b.setup_lines and a.labels == b.labels
    assert a.setup_lines != c.setup_lines


def test_winner_is_told_the_id_that_was_stored(untouched):
    rep = run_once("seat", 5, "READ COMMITTED", "none", seed=21)
    check = next(c for c in rep.checks if c.name.startswith("the stored row"))
    assert check.passed and "database: reservation_id" in check.detail


def test_summary_accounts_for_every_transaction(untouched):
    lines = []
    summaries = run_experiment("slot", 4, ["READ COMMITTED", "SERIALIZABLE"], ["none"], trials=2, seed=30, out=lines.append)
    assert len(summaries) == 2
    for s in summaries:
        assert s["committed"] + s["precheck"] + s["constraint"] + s["aborted"] == s["trials"] * 4
        assert s["committed"] == s["trials"]            # one winner per trial
        assert s["p95_ms"] > 0
    assert any("COMPARISON" in line for line in lines)


def test_single_trial_prints_the_full_report(untouched):
    lines = []
    run_experiment("seat", 3, ["READ COMMITTED"], ["none"], trials=1, seed=40, out=lines.append)
    text = "\n".join(lines)
    assert "Outcome of each worker" in text and "Verification" in text and "COMPARISON" not in text


@pytest.mark.parametrize("args", [
    dict(workers=1), dict(workers=41), dict(isolation="SNAPSHOT"), dict(lock="table"),
])
def test_bad_arguments_are_refused(args):
    kwargs = dict(scenario="seat", workers=3, isolation="READ COMMITTED", lock="none") | args
    with pytest.raises(ValueError):
        run_once(**kwargs)


def test_every_scenario_has_lock_modes():
    assert all(spec.locks and "none" in spec.locks for spec in SCENARIOS.values())


@pytest.mark.parametrize("lock", ["slots", "both"])
def test_slot_race_with_advisory_locks_never_deadlocks(untouched, lock):
    rep = run_once("slot", 8, "READ COMMITTED", lock, seed=50)
    assert rep.passed and rep.committed == 1
    assert not any(r.status == "ABORTED" for r, _ in rep.outcomes)       # same lock order for everyone: no cycle possible


def test_retries_turn_serialization_aborts_into_clean_outcomes(untouched):
    rep = run_once("aircraft", 5, "SERIALIZABLE", "none", seed=51, retries=6)
    assert rep.passed and rep.committed == 1
    assert all("attempts" in r.data for r, _ in rep.outcomes)
    assert max(r.data["attempts"] for r, _ in rep.outcomes) >= 1
    assert rep.retries == 6


def test_summary_separates_serialization_failures_from_deadlocks(untouched):
    [s] = run_experiment("seat", 4, ["SERIALIZABLE"], ["none"], trials=2, seed=52, out=lambda line: None)
    assert s["aborted"] == s["serialization"] + s["deadlock"]
