"""Read-only queries behind the menus.

Every helper ends its transaction (rollback) before returning. Under REPEATABLE READ and
SERIALIZABLE a transaction's snapshot is fixed by its first statement, so leaving a listing's
transaction open would make the following book_seat()/schedule_flight() run on a stale snapshot
and would distort exactly the behavior this project is about.
"""


def _all(conn, sql, params=()):
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.rollback()


def _one(conn, sql, params=()):
    rows = _all(conn, sql, params)
    return rows[0] if rows else None


# ---- passengers / flights / seats (reservation dialogue) ------------------------------------

_PAX = """SELECT p.passenger_id, p.full_name, p.email,
                 (SELECT COUNT(*) FROM reservation r WHERE r.passenger_id = p.passenger_id)
          FROM passenger p"""


def sample_passengers(conn, n=10):
    return sorted(_all(conn, _PAX + " ORDER BY random() LIMIT %s", (n,)))


def search_passengers(conn, text, n=10):
    like = f"%{text}%"
    return _all(conn, _PAX + " WHERE p.full_name ILIKE %s OR p.email ILIKE %s ORDER BY p.passenger_id LIMIT %s", (like, like, n))


def get_passenger(conn, passenger_id):
    return _one(conn, _PAX + " WHERE p.passenger_id = %s", (passenger_id,))


_FLIGHT = """SELECT f.flight_id, o.airport_code || ' -> ' || d.airport_code, f.departure_at, ac.registration,
                    v.capacity - v.seats_reserved, v.capacity
             FROM flight f
             JOIN airport o ON o.airport_id = f.origin_airport_id
             JOIN airport d ON d.airport_id = f.destination_airport_id
             JOIN aircraft ac ON ac.aircraft_id = f.aircraft_id
             JOIN v_flight_seat_availability v ON v.flight_id = f.flight_id"""


def sample_flights_without_reservation(conn, passenger_id, n=10):
    rows = _all(conn, _FLIGHT + """ WHERE NOT EXISTS (SELECT 1 FROM reservation r
                                     WHERE r.flight_id = f.flight_id AND r.passenger_id = %s)
                                   ORDER BY random() LIMIT %s""", (passenger_id, n))
    return sorted(rows, key=lambda r: r[2])


def get_flight(conn, flight_id):
    return _one(conn, _FLIGHT + " WHERE f.flight_id = %s", (flight_id,))


def passenger_holds_seat_on(conn, passenger_id, flight_id):
    return _one(conn, "SELECT s.seat_number FROM reservation r JOIN seat s ON s.seat_id = r.seat_id "
                      "WHERE r.passenger_id = %s AND r.flight_id = %s", (passenger_id, flight_id))


def seat_map(conn, flight_id):
    """(seat_id, seat_number, occupied) for every seat of the flight's aircraft."""
    return _all(conn, """SELECT s.seat_id, s.seat_number, r.reservation_id IS NOT NULL
                         FROM flight f JOIN seat s ON s.aircraft_id = f.aircraft_id
                         LEFT JOIN reservation r ON r.flight_id = f.flight_id AND r.seat_id = s.seat_id
                         WHERE f.flight_id = %s ORDER BY s.seat_id""", (flight_id,))


# ---- aircraft / airports / slots (scheduling dialogue) --------------------------------------

def sample_aircraft(conn, n=10):
    return sorted(_all(conn, """
        SELECT a.aircraft_id, a.registration, a.model, a.capacity,
               (SELECT COUNT(*) FROM flight f WHERE f.aircraft_id = a.aircraft_id),
               lf.arrival_at, ap.airport_code
        FROM aircraft a
        LEFT JOIN LATERAL (SELECT arrival_at, destination_airport_id FROM flight f
                           WHERE f.aircraft_id = a.aircraft_id ORDER BY arrival_at DESC LIMIT 1) lf ON true
        LEFT JOIN airport ap ON ap.airport_id = lf.destination_airport_id
        ORDER BY random() LIMIT %s""", (n,)))


def get_aircraft(conn, aircraft_id):
    return _one(conn, "SELECT aircraft_id, registration, model, capacity FROM aircraft WHERE aircraft_id = %s", (aircraft_id,))


def aircraft_flights(conn, aircraft_id):
    return _all(conn, """SELECT f.flight_id, o.airport_code || ' -> ' || d.airport_code, f.departure_at, f.arrival_at
                         FROM flight f JOIN airport o ON o.airport_id = f.origin_airport_id
                         JOIN airport d ON d.airport_id = f.destination_airport_id
                         WHERE f.aircraft_id = %s ORDER BY f.departure_at""", (aircraft_id,))


def list_airports(conn):
    return _all(conn, "SELECT airport_id, airport_code, name FROM airport ORDER BY airport_code")


def find_airport(conn, text):
    if text.isdigit():
        return _one(conn, "SELECT airport_id, airport_code, name FROM airport WHERE airport_id = %s", (int(text),))
    return _one(conn, "SELECT airport_id, airport_code, name FROM airport WHERE airport_code = %s", (text.upper(),))


def slots_at(conn, airport_id, operation, limit=40):
    """(slots to display, total count)."""
    rows = _all(conn, """SELECT slot_start, slot_end, flight_id FROM airport_slot
                         WHERE airport_id = %s AND operation_type = %s ORDER BY slot_start LIMIT %s""",
                (airport_id, operation, limit))
    total = _one(conn, "SELECT COUNT(*) FROM airport_slot WHERE airport_id = %s AND operation_type = %s",
                 (airport_id, operation))[0]
    return rows, total


def schedule_span(conn):
    return _one(conn, "SELECT MIN(departure_at), MAX(arrival_at) FROM flight")


# ---- previews used for "heads-up" hints (informational; the transaction decides) -----------

def overlapping_slot(conn, airport_id, operation, start):
    return _one(conn, """SELECT flight_id, slot_start FROM airport_slot
                         WHERE airport_id = %s AND operation_type = %s
                           AND tstzrange(slot_start, slot_end, '[)') && tstzrange(%s, %s::timestamptz + interval '15 minutes', '[)')""",
                (airport_id, operation, start, start))


def overlapping_flight(conn, aircraft_id, departure_at, arrival_at):
    if arrival_at <= departure_at:
        return None
    return _one(conn, """SELECT flight_id, departure_at, arrival_at FROM flight
                         WHERE aircraft_id = %s AND tstzrange(departure_at, arrival_at, '[)') && tstzrange(%s, %s, '[)')""",
                (aircraft_id, departure_at, arrival_at))


# ---- after-the-fact verification ------------------------------------------------------------

def seats_free(conn, flight_id):
    return _one(conn, "SELECT seats_available, capacity FROM v_flight_seat_availability WHERE flight_id = %s", (flight_id,))


def flight_with_slots(conn, flight_id):
    return _all(conn, """SELECT s.operation_type, a.airport_code, s.slot_start, s.slot_end
                         FROM airport_slot s JOIN airport a ON a.airport_id = s.airport_id
                         WHERE s.flight_id = %s ORDER BY s.operation_type DESC""", (flight_id,))
