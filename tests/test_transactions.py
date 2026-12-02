"""Phase 3: behavior of book_seat() and schedule_flight() (commit, rollback, rejection, concurrency).

Concurrent tests assert only guarantees PostgreSQL makes. Where an outcome depends on timing or
isolation level (e.g. the aircraft-overlap race, rule R11) the test checks the invariants that must
hold either way and leaves measuring the rest to the Phase 4 experiments.
"""
import threading
import time
from datetime import timedelta

import pytest

from afms.book_seat import LOCK_MODES as SEAT_LOCKS, book_seat
from afms.db import ISOLATION_LEVELS, connect
from afms.integrity import check
from afms.schedule_flight import LOCK_MODES as FLIGHT_LOCKS, LOCK_ORDERS, schedule_flight
from afms.tx import ABORTED, COMMITTED, CONSTRAINT, ENGINE, PRECHECK, REJECTED, Rejected, run_transaction
from tests.conftest import T0, run_concurrently

ISOLATIONS = list(ISOLATION_LEVELS)
H = timedelta(hours=1)


def violations(sb):
    result = check(sb.conn)
    sb.conn.rollback()
    return result


def seat_world(sb, seats=3):
    a, b = sb.airports(2)
    aircraft, seat_ids = sb.aircraft(seats)
    return dict(flight=sb.flight(aircraft, a, b), aircraft=aircraft, seats=seat_ids, pax=sb.passengers(8))


# ---------------------------------------------------------------- book_seat

@pytest.mark.parametrize("lock", SEAT_LOCKS)
def test_book_seat_commits(sb, lock):
    w = seat_world(sb)
    with connect() as conn:
        r = book_seat(conn, w["pax"][0], w["flight"], w["seats"][0], lock=lock)
    assert r.status == COMMITTED and r.ok and "reservation_id" in r.data
    assert sb.counts()[2] == 1


@pytest.mark.parametrize("case,expected", [
    ("no_passenger", "PASSENGER_NOT_FOUND"),
    ("no_flight", "FLIGHT_NOT_FOUND"),
    ("no_seat", "SEAT_NOT_FOUND"),
    ("wrong_aircraft", "SEAT_NOT_ON_AIRCRAFT"),
    ("seat_taken", "SEAT_TAKEN"),
    ("duplicate", "DUPLICATE_RESERVATION"),
])
def test_book_seat_rejections_leave_no_trace(sb, case, expected):
    w = seat_world(sb)
    _, other_seats = sb.aircraft(1)
    with connect() as conn:
        assert book_seat(conn, w["pax"][0], w["flight"], w["seats"][0]).ok  # one existing booking
        before = sb.counts()
        args = {
            "no_passenger": (-1, w["flight"], w["seats"][1]),
            "no_flight": (w["pax"][1], -1, w["seats"][1]),
            "no_seat": (w["pax"][1], w["flight"], -1),
            "wrong_aircraft": (w["pax"][1], w["flight"], other_seats[0]),
            "seat_taken": (w["pax"][1], w["flight"], w["seats"][0]),
            "duplicate": (w["pax"][0], w["flight"], w["seats"][1]),
        }[case]
        r = book_seat(conn, *args)
    assert (r.status, r.reason, r.source) == (REJECTED, expected, PRECHECK)
    assert sb.counts() == before


def test_book_seat_rejects_unknown_lock_mode(sb):
    with connect() as conn, pytest.raises(ValueError):
        book_seat(conn, 1, 1, 1, lock="table")


@pytest.mark.parametrize("lock", SEAT_LOCKS)
@pytest.mark.parametrize("isolation", ISOLATIONS)
def test_concurrent_same_seat_exactly_one_winner(sb, isolation, lock):
    w = seat_world(sb)
    results = run_concurrently(8, lambda c, i: book_seat(c, w["pax"][i], w["flight"], w["seats"][0], lock=lock), isolation)
    assert sum(r.status == COMMITTED for r in results) == 1
    assert all(r.status in (COMMITTED, REJECTED, ABORTED) for r in results)
    assert sb.counts()[2] == 1                      # never a double booking
    assert violations(sb)["R5 reserved seat not on flight aircraft"] == 0


@pytest.mark.parametrize("isolation", ISOLATIONS)
def test_concurrent_same_passenger_exactly_one_reservation(sb, isolation):
    w = seat_world(sb, seats=3)
    results = run_concurrently(3, lambda c, i: book_seat(c, w["pax"][0], w["flight"], w["seats"][i]), isolation)
    assert sum(r.ok for r in results) == 1
    assert sb.counts()[2] == 1


@pytest.mark.parametrize("isolation", ISOLATIONS)
def test_concurrent_distinct_seats_all_succeed_under_locking(sb, isolation):
    """No real conflict: with row-level seat locks every booking should commit under READ COMMITTED."""
    w = seat_world(sb, seats=3)
    results = run_concurrently(3, lambda c, i: book_seat(c, w["pax"][i], w["flight"], w["seats"][i], lock="seat"), isolation)
    assert all(r.status in (COMMITTED, ABORTED) for r in results)
    if isolation == "READ COMMITTED":
        assert all(r.ok for r in results)


# ----------------------------------------------------------- schedule_flight

def sched_world(sb):
    a, b, c = sb.airports(3)
    (x, _), (y, _) = sb.aircraft(), sb.aircraft()
    return dict(a=a, b=b, c=c, x=x, y=y)


@pytest.mark.parametrize("lock", ["none", "aircraft"])
def test_schedule_flight_commits_flight_and_both_slots(sb, lock):
    w = sched_world(sb)
    before = violations(sb)
    with connect() as conn:
        r = schedule_flight(conn, w["x"], w["a"], w["b"], T0, T0 + 2 * H, lock=lock)
    assert r.ok
    assert sb.counts()[:2] == (1, 2)
    rows = sb.conn.execute("SELECT operation_type, airport_id, slot_start FROM airport_slot "
                           "WHERE airport_id IN (%s, %s) ORDER BY operation_type", (w["a"], w["b"])).fetchall()
    sb.conn.rollback()
    assert rows == [("ARRIVAL", w["b"], T0 + 2 * H), ("DEPARTURE", w["a"], T0)]
    assert violations(sb) == before                 # all integrity rules still hold


def test_schedule_flight_rejections_leave_no_trace(sb):
    w = sched_world(sb)
    with connect() as conn:
        assert schedule_flight(conn, w["x"], w["a"], w["b"], T0, T0 + 2 * H).ok
        before = sb.counts()
        cases = {
            "SAME_AIRPORT": (w["y"], w["a"], w["a"], T0, T0 + H),
            "INVALID_TIMES": (w["y"], w["a"], w["b"], T0, T0),
            "AIRCRAFT_NOT_FOUND": (-1, w["a"], w["b"], T0, T0 + H),
            "AIRPORT_NOT_FOUND": (w["y"], w["a"], -1, T0, T0 + H),
            "AIRCRAFT_UNAVAILABLE": (w["x"], w["c"], w["b"], T0 + H, T0 + 3 * H),   # overlaps x's flight
            "DEPARTURE_SLOT_TAKEN": (w["y"], w["a"], w["c"], T0 + timedelta(minutes=10), T0 + 2 * H),
            "ARRIVAL_SLOT_TAKEN": (w["y"], w["c"], w["b"], T0 - H, T0 + 2 * H + timedelta(minutes=5)),
        }
        for reason, args in cases.items():
            r = schedule_flight(conn, *args)
            assert (r.status, r.reason) == (REJECTED, reason), reason
            assert sb.counts() == before, reason


def test_adjacent_slots_are_schedulable(sb):
    w = sched_world(sb)
    with connect() as conn:
        assert schedule_flight(conn, w["x"], w["a"], w["b"], T0, T0 + 2 * H).ok
        # y departs a exactly 15 minutes later and arrives at b exactly 15 minutes later: adjacent, not overlapping
        assert schedule_flight(conn, w["y"], w["a"], w["b"], T0 + timedelta(minutes=15), T0 + 2 * H + timedelta(minutes=15)).ok
    assert sb.counts()[:2] == (2, 4)


def test_schedule_flight_requires_timezone_aware_times(sb):
    w = sched_world(sb)
    with connect() as conn, pytest.raises(ValueError):
        schedule_flight(conn, w["x"], w["a"], w["b"], T0.replace(tzinfo=None), T0.replace(tzinfo=None) + H)


def _wait_for_a_lock_waiter(timeout=10):
    with connect(autocommit=True) as watcher:
        deadline = time.time() + timeout
        while time.time() < deadline:
            n = watcher.execute("SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
                                "AND datname = current_database()").fetchone()[0]
            if n:
                return
            time.sleep(0.05)
    raise AssertionError("no transaction ever blocked")


def test_failure_after_partial_work_rolls_back_everything(sb):
    """Atomicity: the flight row and DEPARTURE slot are inserted, then the ARRIVAL insert loses to a
    concurrent committer. Nothing from the failed transaction may remain."""
    a, b = sb.airports(2)
    (x, _), (blocker_aircraft, _) = sb.aircraft(), sb.aircraft()
    arrival = T0 + 2 * H
    blocker = connect()
    blocker_flight = blocker.execute(
        """INSERT INTO flight (aircraft_id, origin_airport_id, destination_airport_id, departure_at, arrival_at)
           VALUES (%s,%s,%s,%s,%s) RETURNING flight_id""", (blocker_aircraft, a, b, T0 - 5 * H, arrival)).fetchone()[0]
    blocker.execute("INSERT INTO airport_slot (airport_id, flight_id, operation_type, slot_start, slot_end) "
                    "VALUES (%s,%s,'ARRIVAL',%s,%s)", (b, blocker_flight, arrival, arrival + timedelta(minutes=15)))
    # `blocker` holds an uncommitted ARRIVAL slot at b. The pre-check cannot see it (READ COMMITTED).
    box = {}

    def victim():
        with connect() as conn:
            box["r"] = schedule_flight(conn, x, a, b, T0, arrival)

    t = threading.Thread(target=victim)
    t.start()
    _wait_for_a_lock_waiter()          # victim has inserted flight + DEPARTURE slot and is stuck on ARRIVAL
    blocker.commit()
    t.join(timeout=15)
    blocker.close()

    assert (box["r"].status, box["r"].reason, box["r"].source) == (REJECTED, "SLOT_CONFLICT", CONSTRAINT)
    left = sb.conn.execute("SELECT (SELECT COUNT(*) FROM flight WHERE aircraft_id = %s), "
                           "(SELECT COUNT(*) FROM airport_slot WHERE flight_id IN (SELECT flight_id FROM flight WHERE aircraft_id = %s))",
                           (x, x)).fetchone()
    sb.conn.rollback()
    assert left == (0, 0)


@pytest.mark.parametrize("isolation", ISOLATIONS)
def test_concurrent_same_slots_exactly_one_flight(sb, isolation):
    a, b = sb.airports(2)
    aircraft = [sb.aircraft()[0] for _ in range(6)]
    results = run_concurrently(6, lambda c, i: schedule_flight(c, aircraft[i], a, b, T0, T0 + 2 * H), isolation)
    assert sum(r.ok for r in results) == 1
    assert sb.counts()[:2] == (1, 2)
    v = violations(sb)
    assert v["R6 flight without exactly one DEPARTURE and one ARRIVAL slot"] == 0   # never half a flight
    assert v["R7 slot airport does not match flight origin/destination"] == 0


@pytest.mark.parametrize("isolation,lock", [("READ COMMITTED", "aircraft"), ("SERIALIZABLE", "none"), ("SERIALIZABLE", "aircraft")])
def test_same_aircraft_never_double_scheduled_when_protected(sb, isolation, lock):
    """R11 has no database constraint. These combinations must still prevent overlap:
    READ COMMITTED + row lock, and SERIALIZABLE (any lock mode). Unprotected combinations are
    left to the Phase 4 experiments."""
    airports = sb.airports(12)
    aircraft, _ = sb.aircraft()
    before = violations(sb)["R11 aircraft on overlapping flights"]
    # each worker uses its own pair of airports, so only the aircraft is contended
    results = run_concurrently(6, lambda c, i: schedule_flight(
        c, aircraft, airports[2 * i], airports[2 * i + 1], T0, T0 + 2 * H, lock=lock), isolation)
    assert sum(r.ok for r in results) == 1
    assert violations(sb)["R11 aircraft on overlapping flights"] == before


# ------------------------------------------------------- failure classification

def test_serialization_failure_is_classified_as_retryable_abort(sb):
    aircraft, _ = sb.aircraft()
    victim = connect(isolation="REPEATABLE READ")
    victim.execute("SELECT model FROM aircraft WHERE aircraft_id = %s", (aircraft,)).fetchone()  # take the snapshot
    with connect() as other:
        other.execute("UPDATE aircraft SET model = 'changed' WHERE aircraft_id = %s", (aircraft,))
        other.commit()
    r = run_transaction(victim, lambda c: c.execute("UPDATE aircraft SET model = 'mine' WHERE aircraft_id = %s", (aircraft,)) and {})
    victim.close()
    assert (r.status, r.reason, r.retryable, r.source) == (ABORTED, "SERIALIZATION_FAILURE", True, ENGINE)


def test_deadlock_is_classified_as_retryable_abort(sb):
    (x, _), (y, _) = sb.aircraft(), sb.aircraft()
    barrier = threading.Barrier(2)

    def job(conn, i):
        first, second = (x, y) if i == 0 else (y, x)

        def body(c):
            c.execute("SELECT 1 FROM aircraft WHERE aircraft_id = %s FOR UPDATE", (first,))
            barrier.wait(timeout=10)                # both now hold one lock and want the other
            c.execute("SELECT 1 FROM aircraft WHERE aircraft_id = %s FOR UPDATE", (second,))
            return {}
        return run_transaction(conn, body)

    results = run_concurrently(2, job)
    assert sorted(r.status for r in results) == [ABORTED, COMMITTED]
    assert [r.reason for r in results if r.status == ABORTED] == ["DEADLOCK"]


def test_unexpected_errors_are_rolled_back_and_reraised(sb):
    def body(c):
        c.execute("INSERT INTO airport (airport_code, name) VALUES ('QZZ', 'x')")
        raise RuntimeError("boom")
    with connect() as conn:
        with pytest.raises(RuntimeError):
            run_transaction(conn, body)
        assert conn.execute("SELECT COUNT(*) FROM airport WHERE airport_code = 'QZZ'").fetchone()[0] == 0


# ------------------------------------------------- lock modes, step hook, simulated crash

@pytest.mark.parametrize("order", LOCK_ORDERS)
@pytest.mark.parametrize("lock", FLIGHT_LOCKS)
def test_every_schedule_lock_mode_commits_a_flight(sb, lock, order):
    w = sched_world(sb)
    before = violations(sb)
    with connect() as conn:
        assert schedule_flight(conn, w["x"], w["a"], w["b"], T0, T0 + 2 * H, lock=lock, lock_order=order).ok
    assert sb.counts()[:2] == (1, 2)
    assert violations(sb) == before


def test_schedule_flight_rejects_unknown_lock_arguments(sb):
    w = sched_world(sb)
    with connect() as conn:
        with pytest.raises(ValueError):
            schedule_flight(conn, w["x"], w["a"], w["b"], T0, T0 + H, lock="table")
        with pytest.raises(ValueError):
            schedule_flight(conn, w["x"], w["a"], w["b"], T0, T0 + H, lock_order="sideways")


def test_advisory_slot_locks_are_released_at_commit_and_at_rollback(sb):
    w = sched_world(sb)
    with connect() as conn:
        assert schedule_flight(conn, w["x"], w["a"], w["b"], T0, T0 + 2 * H, lock="slots").ok                # commit
        assert schedule_flight(conn, w["y"], w["a"], w["b"], T0, T0 + 2 * H, lock="slots").status == REJECTED  # rollback
    with connect(autocommit=True) as other:
        for airport, op in ((w["a"], 1), (w["b"], 2)):                                                       # free again?
            assert other.execute("SELECT pg_try_advisory_lock(%s::int, %s::int)", (airport, op)).fetchone()[0]
            other.execute("SELECT pg_advisory_unlock(%s::int, %s::int)", (airport, op))


def test_step_hook_reports_each_step_in_order(sb):
    w = sched_world(sb)
    seen = []
    with connect() as conn:
        schedule_flight(conn, w["x"], w["a"], w["b"], T0, T0 + 2 * H, lock="both", on_step=seen.append)
    assert seen == ["aircraft_locked", "slot_locked_1", "slot_locked_2", "locked", "checked",
                    "flight_inserted", "departure_slot_inserted", "arrival_slot_inserted"]
    s = seat_world(sb)
    seen.clear()
    with connect() as conn:
        book_seat(conn, s["pax"][0], s["flight"], s["seats"][0], lock="seat", on_step=seen.append)
    assert seen == ["locked", "checked", "inserted"]


class Crash(Exception):
    pass


def _crash_at(step_name):
    def hook(step):
        if step == step_name:
            raise Crash(step)
    return hook


@pytest.mark.parametrize("step", ["flight_inserted", "departure_slot_inserted", "arrival_slot_inserted"])
def test_crash_mid_schedule_flight_rolls_back_everything(sb, step):
    """A failure after partial work leaves no flight and no slot: atomicity."""
    w = sched_world(sb)
    before = sb.counts()
    with connect() as conn:
        with pytest.raises(Crash):
            schedule_flight(conn, w["x"], w["a"], w["b"], T0, T0 + 2 * H, on_step=_crash_at(step))
        assert conn.execute("SELECT COUNT(*) FROM flight WHERE aircraft_id = %s", (w["x"],)).fetchone()[0] == 0   # own view too
    assert sb.counts() == before


def test_crash_mid_booking_rolls_back_the_reservation(sb):
    w = seat_world(sb)
    with connect() as conn:
        with pytest.raises(Crash):
            book_seat(conn, w["pax"][0], w["flight"], w["seats"][0], on_step=_crash_at("inserted"))
    assert sb.counts()[2] == 0
    with connect() as conn:
        assert book_seat(conn, w["pax"][0], w["flight"], w["seats"][0]).ok          # the seat is still bookable
