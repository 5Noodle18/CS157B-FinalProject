"""Dashboard dialogues driven by scripted keyboard input (no terminal needed)."""
import pytest

from dashboard.__main__ import main
from dashboard.flows import reserve_seat, schedule_new_flight
from dashboard.session import Session
from dashboard.ui import Back, parse_utc, render_seat_map


@pytest.fixture
def session():
    s = Session()
    s.reconnect()
    yield s
    s.close()


def type_in(monkeypatch, *answers):
    queue = iter(answers)

    def fake_input(prompt=""):
        print(prompt, end="")      # echo like a terminal would, so tests can read the prompts
        return next(queue)

    monkeypatch.setattr("builtins.input", fake_input)


def seat_world(sb):
    a, b = sb.airports(2)
    aircraft, seats = sb.aircraft(3)
    return sb.flight(aircraft, a, b), sb.passengers(2), seats


def test_reserve_flow_commits(sb, session, monkeypatch, capsys):
    flight, (p1, _), _ = seat_world(sb)
    type_in(monkeypatch, str(p1), str(flight), "2A", "")
    reserve_seat(session)
    out = capsys.readouterr().out
    assert "RESULT: COMMITTED" in out and "2 of 3 seats free" in out
    assert sb.counts()[2] == 1


def test_reserve_flow_shows_occupied_seat_and_rejects_it(sb, session, monkeypatch, capsys):
    flight, (p1, p2), _ = seat_world(sb)
    type_in(monkeypatch, str(p1), str(flight), "1A", "", str(p2), str(flight), "1A", "")
    reserve_seat(session)
    reserve_seat(session)
    out = capsys.readouterr().out
    assert "XXX" in out                                   # second seat map shows the taken seat
    assert "REJECTED - SEAT_TAKEN" in out
    assert "The transaction was rolled back" in out
    assert sb.counts()[2] == 1


def test_reserve_flow_duplicate_passenger_is_flagged_and_rejected(sb, session, monkeypatch, capsys):
    flight, (p1, _), _ = seat_world(sb)
    type_in(monkeypatch, str(p1), str(flight), "1A", "", str(p1), str(flight), "2A", "")
    reserve_seat(session)
    reserve_seat(session)
    out = capsys.readouterr().out
    assert "already holds seat 1A" in out
    assert "REJECTED - DUPLICATE_RESERVATION" in out
    assert sb.counts()[2] == 1


def test_reserve_flow_rejects_seat_from_another_aircraft(sb, session, monkeypatch, capsys):
    flight, (p1, _), _ = seat_world(sb)
    _, foreign = sb.aircraft(1)
    type_in(monkeypatch, str(p1), str(flight), str(foreign[0]), "")
    reserve_seat(session)
    out = capsys.readouterr().out
    assert "REJECTED - SEAT_NOT_ON_AIRCRAFT" in out
    assert sb.counts()[2] == 0


def test_reserve_flow_reprompts_on_bad_input(sb, session, monkeypatch, capsys):
    flight, (p1, _), _ = seat_world(sb)
    type_in(monkeypatch, "zzzz-nobody", "999999999", str(p1), "abc", str(flight), "ZZ9", "3A", "")
    reserve_seat(session)
    out = capsys.readouterr().out
    assert "No passenger matches" in out and "No passenger with id" in out
    assert "Please type a flight_id" in out and "Not a seat on this flight" in out
    assert "RESULT: COMMITTED" in out


def test_quitting_before_confirmation_changes_nothing(sb, session, monkeypatch):
    flight, (p1, _), _ = seat_world(sb)
    type_in(monkeypatch, str(p1), str(flight), "1A", "q")
    with pytest.raises(Back):
        reserve_seat(session)
    assert sb.counts()[2] == 0


def test_schedule_flow_commit_conflict_and_adjacent(sb, session, monkeypatch, capsys):
    a, b = sb.airports(2)
    (x, _), (y, _), (z, _) = sb.aircraft(), sb.aircraft(), sb.aircraft()
    type_in(monkeypatch,
            str(x), str(a), str(b), "2030-01-01 12:00", "2030-01-01 14:00", "",    # commits
            str(y), str(a), str(b), "2030-01-01 12:05", "2030-01-01 14:00", "",    # overlaps both slots
            str(z), str(a), str(b), "2030-01-01 12:15", "2030-01-01 14:15", "")    # adjacent: allowed
    schedule_new_flight(session)
    assert sb.counts()[:2] == (1, 2)
    schedule_new_flight(session)
    assert sb.counts()[:2] == (1, 2)                       # rejection left nothing behind
    schedule_new_flight(session)
    assert sb.counts()[:2] == (2, 4)
    out = capsys.readouterr().out
    assert out.count("RESULT: COMMITTED") == 2
    assert "REJECTED - DEPARTURE_SLOT_TAKEN" in out
    assert "Heads-up: overlaps the DEPARTURE slot" in out


def test_schedule_flow_rejects_aircraft_double_booking(sb, session, monkeypatch, capsys):
    a, b, c, d = sb.airports(4)
    (x, _), = [sb.aircraft()]
    type_in(monkeypatch,
            str(x), str(a), str(b), "2030-01-01 12:00", "2030-01-01 14:00", "",
            str(x), str(c), str(d), "2030-01-01 13:00", "2030-01-01 15:00", "")
    schedule_new_flight(session)
    schedule_new_flight(session)
    out = capsys.readouterr().out
    assert "REJECTED - AIRCRAFT_UNAVAILABLE" in out and "Heads-up: this aircraft already has flight" in out
    assert sb.counts()[:2] == (1, 2)


def test_schedule_flow_reprompts_on_bad_date_and_airport(sb, session, monkeypatch, capsys):
    a, b = sb.airports(2)
    x, _ = sb.aircraft()
    type_in(monkeypatch, str(x), "XXX", str(a), str(b), "tomorrow", "2030-01-01 12:00", "2030-01-01 14:00", "")
    schedule_new_flight(session)
    out = capsys.readouterr().out
    assert "No such airport." in out and "Could not read that" in out
    assert "RESULT: COMMITTED" in out


def test_seat_map_rendering():
    seats = [(i, f"{r}{l}", (r, l) == (1, "B")) for i, (r, l) in enumerate(((r, l) for r in (1, 2) for l in "ABCDEF"), 1)]
    lines = render_seat_map(seats)
    assert len(lines) == 3 and "|" in lines[0]
    assert "XXX" in lines[1] and "XXX" not in lines[2]
    assert "2F" in lines[2]


def test_parse_utc():
    assert parse_utc("2027-01-05 14:30").hour == 14
    assert parse_utc("nonsense") is None and parse_utc("2027-01-05") is None


def test_main_menu_and_settings(sb, monkeypatch, capsys):
    type_in(monkeypatch, "9", "3", "3", "2", "", "q")      # junk, settings: SERIALIZABLE, seat lock, keep, quit
    code = main()
    out = capsys.readouterr().out
    if code == 1 and "database is empty" in out:
        pytest.skip("no seed data: run python scripts/generate_data.py --reset")
    assert code == 0
    assert "Connection to DB established" in out and "Please type 1, 2, 3, 4, 5, 6, 7 or q." in out
    assert "isolation SERIALIZABLE" in out and "book_seat lock=seat" in out


def test_concurrency_experiment_menu_runs_a_race(sb, session, monkeypatch, capsys):
    from dashboard.lab import concurrency_experiment
    if sb.conn.execute("SELECT COUNT(*) FROM flight").fetchone()[0] == 0:
        pytest.skip("no seed data: run python scripts/generate_data.py --reset")
    # scenario 1 (seat), 4 workers, isolation 1, lock 1 (none), 1 trial, 0 retries, confirm
    type_in(monkeypatch, "1", "4", "1", "1", "1", "0", "")
    concurrency_experiment(session)
    out = capsys.readouterr().out
    assert "CONCURRENCY EXPERIMENT: Same seat" in out
    assert "exactly one transaction committed" in out and "RESULT: the database stayed correct." in out


def test_locking_demo_menu_blocking_and_deadlock(sb, session, monkeypatch, capsys):
    from dashboard.lab import locking_demo
    if sb.conn.execute("SELECT COUNT(*) FROM flight").fetchone()[0] == 0:
        pytest.skip("no seed data: run python scripts/generate_data.py --reset")
    type_in(monkeypatch, "1", "1", "2", "")            # lock-wait demo, READ COMMITTED, lock=seat
    locking_demo(session)
    out = capsys.readouterr().out
    assert "one transaction waits for another" in out and "WAITING for a lock" in out and "RESULT: as expected." in out
    type_in(monkeypatch, "2", "1", "2", "")            # deadlock demo, canonical order only
    locking_demo(session)
    out = capsys.readouterr().out
    assert "no deadlock: both transactions took the locks in the same order" in out and "RESULT: as expected." in out


def test_crash_demo_menu(sb, session, monkeypatch, capsys):
    from dashboard.lab import crash_demo
    if sb.conn.execute("SELECT COUNT(*) FROM flight").fetchone()[0] == 0:
        pytest.skip("no seed data: run python scripts/generate_data.py --reset")
    type_in(monkeypatch, "", "", "")                    # defaults: lock=both, killed after the departure slot, confirm
    crash_demo(session)
    out = capsys.readouterr().out
    assert "CRASH DEMO" in out and "KILLED with SIGKILL" in out and "RESULT: as expected." in out


def test_performance_menu_runs_and_saves_a_chart(sb, session, monkeypatch, capsys, tmp_path):
    pytest.importorskip("matplotlib")
    import experiments.performance as perf
    from dashboard.lab import performance_run
    if sb.conn.execute("SELECT COUNT(*) FROM flight").fetchone()[0] == 0:
        pytest.skip("no seed data: run python scripts/generate_data.py --reset")
    monkeypatch.setattr(perf, "DEFAULT_OUT", tmp_path)
    # seat workload, compare isolation levels, quick load levels, 60 transactions, medium contention, 1 repetition, confirm
    type_in(monkeypatch, "1", "1", "1", "60", "2", "1", "")
    performance_run(session)
    out = capsys.readouterr().out
    assert "commits/s" in out and "saved chart" in out
    assert len(list(tmp_path.glob("seat_w1-4_rc-rr-ser_lock-none_c30_*.png"))) == 1
