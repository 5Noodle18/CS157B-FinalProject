"""Crash demo (experiments/recovery.py): a client killed mid-transaction, and what the log says."""
import pytest

from afms.db import connect
from afms.integrity import row_counts
from experiments.recovery import CRASH_STEPS, Capabilities, format_crash_demo, probe, run_crash_demo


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
        stuck = c.execute("SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction' "
                          "AND pid <> pg_backend_pid()").fetchone()[0]
        assert stuck == 0, "the killed transaction was not cleaned up by the server"


def failed(rep):
    return [c for c in rep.checks if not c.passed]


def test_default_demo(untouched):
    rep = run_crash_demo()
    assert rep.passed, failed(rep)
    assert rep.extra["c_blocked"]                                     # lock=both: C waited behind B
    if rep.extra["log_source"] != "unavailable":
        assert rep.extra["ends"] == {"A": "COMMIT", "B": "ABORT", "C": "COMMIT"}


@pytest.mark.parametrize("lock", ["none", "both"])
@pytest.mark.parametrize("crash_at", CRASH_STEPS)
def test_every_crash_point_and_lock_mode(untouched, crash_at, lock):
    rep = run_crash_demo(lock, crash_at)
    assert rep.passed, failed(rep)
    assert rep.extra["c_blocked"] == (lock != "none")                 # no explicit lock, nothing to wait for


def test_works_without_record_level_log(untouched):
    rep = run_crash_demo(log_tier="none")
    assert rep.passed, failed(rep)
    text = "\n".join(format_crash_demo(rep))
    assert "A = committed, B = aborted, C = committed" in text


def test_degrades_when_the_role_has_no_special_privileges(untouched, monkeypatch):
    limited = Capabilities("16.x", 160000, False, False, False, None, ["pg_walinspect is installed but this role may not call it"])
    monkeypatch.setattr("experiments.recovery.probe", lambda ctl: limited)
    rep = run_crash_demo()
    assert rep.passed, failed(rep)
    text = "\n".join(format_crash_demo(rep))
    assert "Individual log records are not available" in text and "may not call it" in text


def test_waldump_tier_when_readable(untouched):
    rep = run_crash_demo(log_tier="waldump")
    if rep.extra["log_source"] != "pg_waldump":
        pytest.skip("pg_waldump cannot read this server's log files from here")
    assert rep.passed, failed(rep)
    assert rep.extra["ends"] == {"A": "COMMIT", "B": "ABORT", "C": "COMMIT"}


def test_probe_reports_something_sensible():
    with connect(autocommit=True) as c:
        caps = probe(c)
    assert caps.version_num >= 100000 and isinstance(caps.superuser, bool)
    assert caps.walinspect in (True, False) and caps.pageinspect in (True, False)


def test_output_names_the_key_facts(untouched):
    text = "\n".join(format_crash_demo(run_crash_demo()))
    for needle in ("While B is alive", "After the kill", "The write-ahead log", "Locks B holds", "RESULT: as expected."):
        assert needle in text


@pytest.mark.parametrize("kwargs", [dict(lock="table"), dict(crash_at="never"), dict(log_tier="telepathy")])
def test_bad_arguments_are_refused(kwargs):
    with pytest.raises(ValueError):
        run_crash_demo(**kwargs)
