"""Schema integrity tests. Every test runs inside a transaction that is rolled back,
so the seeded dataset is never modified. Constraint failures use savepoints so one
rejected statement does not abort the rest of the test."""
from datetime import datetime, timedelta, timezone

import pytest
from psycopg import errors

from afms.db import connect
from afms.integrity import check

T0 = datetime(2030, 1, 1, 12, 0, tzinfo=timezone.utc)  # far from the seeded data
SLOT = timedelta(minutes=15)


@pytest.fixture
def conn():
    with connect() as c:
        yield c
        c.rollback()


def one(conn, sql, params=()):
    return conn.execute(sql, params).fetchone()[0]


def rejected(conn, exc, sql, params=()):
    with pytest.raises(exc):
        with conn.transaction():
            conn.execute(sql, params)


# --- small builders -------------------------------------------------------

def make_airport(conn, code="ZZA"):
    return one(conn, "INSERT INTO airport (airport_code, name) VALUES (%s, 'Test') RETURNING airport_id", (code,))


def make_aircraft(conn, reg="TEST1", seats=2):
    a = one(conn, "INSERT INTO aircraft (registration, model, capacity) VALUES (%s, 'T', %s) RETURNING aircraft_id", (reg, seats))
    ids = [one(conn, "INSERT INTO seat (aircraft_id, seat_number) VALUES (%s, %s) RETURNING seat_id", (a, f"{i}A"))
           for i in range(1, seats + 1)]
    return a, ids


def make_flight(conn, aircraft, origin, dest, dep=T0, hours=2):
    return one(conn, """INSERT INTO flight (aircraft_id, origin_airport_id, destination_airport_id, departure_at, arrival_at)
                        VALUES (%s, %s, %s, %s, %s) RETURNING flight_id""",
               (aircraft, origin, dest, dep, dep + timedelta(hours=hours)))


def make_passenger(conn, n=1):
    return one(conn, "INSERT INTO passenger (full_name, email) VALUES ('P', %s) RETURNING passenger_id", (f"p{n}@x.test",))


def make_slot(conn, airport, flight, op, start, length=SLOT):
    return conn.execute("""INSERT INTO airport_slot (airport_id, flight_id, operation_type, slot_start, slot_end)
                           VALUES (%s, %s, %s, %s, %s)""", (airport, flight, op, start, start + length))


@pytest.fixture
def world(conn):
    a, b = make_airport(conn, "ZZA"), make_airport(conn, "ZZB")
    craft, seats = make_aircraft(conn)
    flights = [make_flight(conn, craft, a, b, T0 + timedelta(days=i)) for i in range(3)]
    return dict(a=a, b=b, craft=craft, seats=seats, flights=flights)


# --- reservations ---------------------------------------------------------

def test_reservation_happy_path_and_availability_view(conn, world):
    f, s = world["flights"][0], world["seats"]
    p = make_passenger(conn)
    assert one(conn, "SELECT seats_available FROM v_flight_seat_availability WHERE flight_id=%s", (f,)) == 2
    conn.execute("INSERT INTO reservation (passenger_id, flight_id, seat_id) VALUES (%s,%s,%s)", (p, f, s[0]))
    assert one(conn, "SELECT seats_available FROM v_flight_seat_availability WHERE flight_id=%s", (f,)) == 1
    assert one(conn, "SELECT seats_reserved FROM v_flight_seat_availability WHERE flight_id=%s", (f,)) == 1
    open_seats = [r[0] for r in conn.execute("SELECT seat_id FROM v_flight_open_seats WHERE flight_id=%s", (f,))]
    assert open_seats == [s[1]]


def test_passenger_cannot_book_same_flight_twice(conn, world):
    f, s = world["flights"][0], world["seats"]
    p = make_passenger(conn)
    conn.execute("INSERT INTO reservation (passenger_id, flight_id, seat_id) VALUES (%s,%s,%s)", (p, f, s[0]))
    rejected(conn, errors.UniqueViolation,
             "INSERT INTO reservation (passenger_id, flight_id, seat_id) VALUES (%s,%s,%s)", (p, f, s[1]))


def test_seat_cannot_be_booked_twice_on_a_flight(conn, world):
    f, s = world["flights"][0], world["seats"]
    conn.execute("INSERT INTO reservation (passenger_id, flight_id, seat_id) VALUES (%s,%s,%s)", (make_passenger(conn, 1), f, s[0]))
    rejected(conn, errors.UniqueViolation,
             "INSERT INTO reservation (passenger_id, flight_id, seat_id) VALUES (%s,%s,%s)", (make_passenger(conn, 2), f, s[0]))


def test_same_seat_and_passenger_allowed_on_different_flights(conn, world):
    s, p = world["seats"][0], make_passenger(conn)
    for f in world["flights"]:
        conn.execute("INSERT INTO reservation (passenger_id, flight_id, seat_id) VALUES (%s,%s,%s)", (p, f, s))


def test_reservation_foreign_keys(conn, world):
    rejected(conn, errors.ForeignKeyViolation,
             "INSERT INTO reservation (passenger_id, flight_id, seat_id) VALUES (-1,%s,%s)", (world["flights"][0], world["seats"][0]))


def test_seat_number_unique_per_aircraft(conn, world):
    rejected(conn, errors.UniqueViolation, "INSERT INTO seat (aircraft_id, seat_number) VALUES (%s, '1A')", (world["craft"],))


# --- flights --------------------------------------------------------------

def test_flight_checks(conn, world):
    a, craft = world["a"], world["craft"]
    sql = """INSERT INTO flight (aircraft_id, origin_airport_id, destination_airport_id, departure_at, arrival_at)
             VALUES (%s,%s,%s,%s,%s)"""
    rejected(conn, errors.CheckViolation, sql, (craft, a, a, T0, T0 + timedelta(hours=1)))            # origin = destination
    rejected(conn, errors.CheckViolation, sql, (craft, a, world["b"], T0, T0))                          # arrival not after departure
    rejected(conn, errors.CheckViolation, sql, (craft, a, world["b"], T0, T0 - timedelta(hours=1)))


# --- airport slots (R8, R9) ----------------------------------------------

def test_overlapping_slots_rejected(conn, world):
    a, f = world["a"], world["flights"]
    make_slot(conn, a, f[0], "DEPARTURE", T0)
    with pytest.raises(errors.ExclusionViolation):
        with conn.transaction():
            make_slot(conn, a, f[1], "DEPARTURE", T0 + timedelta(minutes=10))   # partial overlap
    with pytest.raises(errors.ExclusionViolation):
        with conn.transaction():
            make_slot(conn, a, f[2], "DEPARTURE", T0)                            # identical interval


def test_adjacent_slots_allowed(conn, world):
    a, f = world["a"], world["flights"]
    make_slot(conn, a, f[0], "DEPARTURE", T0)
    make_slot(conn, a, f[1], "DEPARTURE", T0 + SLOT)                             # starts exactly when the first ends
    make_slot(conn, a, f[2], "DEPARTURE", T0 - SLOT)                             # ends exactly when the first starts


def test_arrival_and_departure_do_not_conflict(conn, world):
    a, f = world["a"], world["flights"]
    make_slot(conn, a, f[0], "DEPARTURE", T0)
    make_slot(conn, a, f[1], "ARRIVAL", T0)


def test_different_airports_do_not_conflict(conn, world):
    f = world["flights"]
    make_slot(conn, world["a"], f[0], "DEPARTURE", T0)
    make_slot(conn, world["b"], f[1], "DEPARTURE", T0)


def test_slot_length_and_order_checks(conn, world):
    a, f = world["a"], world["flights"][0]
    with pytest.raises(errors.CheckViolation):
        with conn.transaction():
            make_slot(conn, a, f, "DEPARTURE", T0, length=timedelta(minutes=30))
    with pytest.raises(errors.CheckViolation):
        with conn.transaction():
            make_slot(conn, a, f, "DEPARTURE", T0, length=timedelta(minutes=-15))
    with pytest.raises(errors.CheckViolation):
        with conn.transaction():
            make_slot(conn, a, f, "TAXI", T0)


def test_flight_has_at_most_one_slot_per_operation(conn, world):
    a, f = world["a"], world["flights"][0]
    make_slot(conn, a, f, "DEPARTURE", T0)
    with pytest.raises(errors.UniqueViolation):
        with conn.transaction():
            make_slot(conn, a, f, "DEPARTURE", T0 + timedelta(hours=3))


# --- rules enforced by the transactions, detected by v_integrity_check ----

def test_integrity_view_detects_seat_from_wrong_aircraft(conn, world):
    """R5 is not a DB constraint (decision D3): the DB accepts it, the check view flags it."""
    other, other_seats = make_aircraft(conn, "TEST2", 1)
    before = check(conn)["R5 reserved seat not on flight aircraft"]
    conn.execute("INSERT INTO reservation (passenger_id, flight_id, seat_id) VALUES (%s,%s,%s)",
                 (make_passenger(conn), world["flights"][0], other_seats[0]))
    assert check(conn)["R5 reserved seat not on flight aircraft"] == before + 1


def test_integrity_view_detects_flight_without_slots(conn, world):
    before = check(conn)["R6 flight without exactly one DEPARTURE and one ARRIVAL slot"]
    make_flight(conn, world["craft"], world["a"], world["b"], T0 + timedelta(days=30))
    assert check(conn)["R6 flight without exactly one DEPARTURE and one ARRIVAL slot"] == before + 1


def test_integrity_view_detects_overlapping_aircraft_flights(conn, world):
    before = check(conn)["R11 aircraft on overlapping flights"]
    make_flight(conn, world["craft"], world["a"], world["b"], T0 + timedelta(days=60))
    make_flight(conn, world["craft"], world["b"], world["a"], T0 + timedelta(days=60, hours=1))
    assert check(conn)["R11 aircraft on overlapping flights"] == before + 1


def test_seeded_data_has_no_violations(conn):
    if one(conn, "SELECT COUNT(*) FROM flight") == 0:
        pytest.skip("no seed data: run python scripts/generate_data.py --reset")
    assert {k: v for k, v in check(conn).items() if v} == {}
