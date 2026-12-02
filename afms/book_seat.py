"""Transaction 1: book_seat(). Reserve one seat on one flight for one passenger."""
from typing import Callable

import psycopg

from afms.tx import Rejected, TxResult, run_transaction

LOCK_MODES = ("none", "seat", "flight")

_CONSTRAINT_REASONS = {
    "reservation_flight_id_seat_id_key": "SEAT_TAKEN",
    "reservation_passenger_id_flight_id_key": "DUPLICATE_RESERVATION",
}


def book_seat(
    conn: psycopg.Connection,
    passenger_id: int,
    flight_id: int,
    seat_id: int,
    *,
    lock: str = "none",
    on_step: Callable[[str], None] | None = None,
) -> TxResult:
    """Run the whole booking as one transaction on `conn`.

    lock controls explicit row locking (a Phase 4 experiment variable):
      "none"   plain reads; the UNIQUE constraints are the only guard against races.
      "seat"   SELECT ... FOR UPDATE on the seat row (serializes bookings of that seat).
      "flight" SELECT ... FOR UPDATE on the flight row (serializes all bookings on the flight).
    Correctness never depends on the mode: UNIQUE(flight_id, seat_id) and
    UNIQUE(passenger_id, flight_id) always back the pre-checks, so a lost race
    surfaces as a rejection, never as a double booking.

    on_step, if given, is called inside the open transaction with the name of the step just
    completed: "locked" (lookups and any requested locks done), "checked" (all pre-checks
    passed), "inserted" (row inserted, not yet committed). It can pause the transaction to
    choreograph a demo, or raise to simulate a crash (the transaction is then rolled back).
    """
    if lock not in LOCK_MODES:
        raise ValueError(f"lock must be one of {LOCK_MODES}")
    step = on_step or (lambda name: None)

    def body(c: psycopg.Connection) -> dict:
        # 1. passenger exists
        if c.execute("SELECT 1 FROM passenger WHERE passenger_id = %s", (passenger_id,)).fetchone() is None:
            raise Rejected("PASSENGER_NOT_FOUND")

        # 2. flight exists (lock it first when locking at flight granularity)
        sql = "SELECT aircraft_id FROM flight WHERE flight_id = %s" + (" FOR UPDATE" if lock == "flight" else "")
        flight = c.execute(sql, (flight_id,)).fetchone()
        if flight is None:
            raise Rejected("FLIGHT_NOT_FOUND")

        # 3. seat exists and belongs to the flight's aircraft (rule R5, enforced here, see D3)
        sql = "SELECT aircraft_id FROM seat WHERE seat_id = %s" + (" FOR UPDATE" if lock == "seat" else "")
        seat = c.execute(sql, (seat_id,)).fetchone()
        if seat is None:
            raise Rejected("SEAT_NOT_FOUND")
        if seat[0] != flight[0]:
            raise Rejected("SEAT_NOT_ON_AIRCRAFT")
        step("locked")

        # 4. seat not already reserved on this flight
        if c.execute("SELECT 1 FROM reservation WHERE flight_id = %s AND seat_id = %s", (flight_id, seat_id)).fetchone():
            raise Rejected("SEAT_TAKEN")

        # 5. passenger has no reservation on this flight yet
        if c.execute("SELECT 1 FROM reservation WHERE flight_id = %s AND passenger_id = %s", (flight_id, passenger_id)).fetchone():
            raise Rejected("DUPLICATE_RESERVATION")
        step("checked")

        # 6. insert; a concurrent winner makes a UNIQUE constraint fire here instead
        reservation_id = c.execute(
            "INSERT INTO reservation (passenger_id, flight_id, seat_id) VALUES (%s, %s, %s) RETURNING reservation_id",
            (passenger_id, flight_id, seat_id),
        ).fetchone()[0]
        step("inserted")
        return {"reservation_id": reservation_id}

    # 7. commit happens in run_transaction
    return run_transaction(conn, body, constraint_reasons=_CONSTRAINT_REASONS)
