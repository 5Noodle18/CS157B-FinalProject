"""Transaction 2: schedule_flight(). Create a flight plus its DEPARTURE and ARRIVAL slots atomically."""
from datetime import datetime, timedelta
from typing import Callable

import psycopg

from afms.tx import Rejected, TxResult, run_transaction

LOCK_MODES = ("none", "aircraft", "slots", "both")
LOCK_ORDERS = ("canonical", "reversed")
SLOT_LENGTH = timedelta(minutes=15)
_OP_CODE = {"DEPARTURE": 1, "ARRIVAL": 2}


def schedule_flight(
    conn: psycopg.Connection,
    aircraft_id: int,
    origin_airport_id: int,
    destination_airport_id: int,
    departure_at: datetime,
    arrival_at: datetime,
    *,
    lock: str = "none",
    lock_order: str = "canonical",
    on_step: Callable[[str], None] | None = None,
) -> TxResult:
    """Run the whole scheduling operation as one transaction on `conn`.

    The DEPARTURE slot starts at departure_at (origin airport) and the ARRIVAL slot starts at
    arrival_at (destination airport), each 15 minutes long (decision D8).

    lock controls explicit locking (a Phase 4 experiment variable):
      "none"     plain reads.
      "aircraft" SELECT ... FOR UPDATE on the aircraft row (protects rule R11).
      "slots"    transaction-scoped advisory locks on the two airport resources
                 (origin, DEPARTURE) and (destination, ARRIVAL), taken before the checks. A resource is
                 the whole airport-and-operation, not one time interval: coarse, but it exists before
                 any slot row does, which row locks cannot offer.
      "both"     aircraft row first, then the slot resources.
    lock_order only affects the two slot locks. "canonical" takes them in a fixed global order
    (airport_id, then operation), so no two transactions can wait on each other. "reversed" takes
    them in the opposite order; it exists solely to reproduce a deadlock on demand.

    The airport-slot rules are always backed by the GiST exclusion constraint. The aircraft-overlap
    rule (R11) has NO database backstop (decision D3): it relies on the pre-check, the lock mode and
    the isolation level. v_integrity_check reports violations.

    on_step, if given, is called inside the open transaction with the name of the step just
    completed: "aircraft_locked", "slot_locked_1", "slot_locked_2", "locked" (all requested locks
    held), "checked", "flight_inserted", "departure_slot_inserted", "arrival_slot_inserted". It can
    pause the transaction to choreograph a demo, or raise to simulate a crash (rolled back).
    """
    if lock not in LOCK_MODES:
        raise ValueError(f"lock must be one of {LOCK_MODES}")
    if lock_order not in LOCK_ORDERS:
        raise ValueError(f"lock_order must be one of {LOCK_ORDERS}")
    if departure_at.tzinfo is None or arrival_at.tzinfo is None:
        raise ValueError("departure_at and arrival_at must be timezone-aware")
    step = on_step or (lambda name: None)
    lock_aircraft = lock in ("aircraft", "both")
    lock_slots = lock in ("slots", "both")

    def body(c: psycopg.Connection) -> dict:
        if origin_airport_id == destination_airport_id:
            raise Rejected("SAME_AIRPORT")
        if arrival_at <= departure_at:
            raise Rejected("INVALID_TIMES")

        # 1. aircraft exists (locked if requested) and airports exist
        sql = "SELECT 1 FROM aircraft WHERE aircraft_id = %s" + (" FOR UPDATE" if lock_aircraft else "")
        if c.execute(sql, (aircraft_id,)).fetchone() is None:
            raise Rejected("AIRCRAFT_NOT_FOUND")
        if lock_aircraft:
            step("aircraft_locked")
        found = c.execute("SELECT COUNT(*) FROM airport WHERE airport_id IN (%s, %s)",
                          (origin_airport_id, destination_airport_id)).fetchone()[0]
        if found != 2:
            raise Rejected("AIRPORT_NOT_FOUND")

        if lock_slots:
            resources = sorted([(origin_airport_id, "DEPARTURE"), (destination_airport_id, "ARRIVAL")],
                               key=lambda r: (r[0], _OP_CODE[r[1]]))
            if lock_order == "reversed":
                resources.reverse()
            for n, (airport, op) in enumerate(resources, 1):
                c.execute("SELECT pg_advisory_xact_lock(%s::int, %s::int)", (airport, _OP_CODE[op]))
                step(f"slot_locked_{n}")
        step("locked")

        #    aircraft availability (D2): no other flight of this aircraft overlaps in time
        if c.execute(
            """SELECT 1 FROM flight WHERE aircraft_id = %s
               AND tstzrange(departure_at, arrival_at, '[)') && tstzrange(%s, %s, '[)')""",
            (aircraft_id, departure_at, arrival_at),
        ).fetchone():
            raise Rejected("AIRCRAFT_UNAVAILABLE")

        # 2 + 3. slot conflicts at both airports
        for airport, op, start, reason in (
            (origin_airport_id, "DEPARTURE", departure_at, "DEPARTURE_SLOT_TAKEN"),
            (destination_airport_id, "ARRIVAL", arrival_at, "ARRIVAL_SLOT_TAKEN"),
        ):
            if c.execute(
                """SELECT 1 FROM airport_slot WHERE airport_id = %s AND operation_type = %s
                   AND tstzrange(slot_start, slot_end, '[)') && tstzrange(%s, %s, '[)')""",
                (airport, op, start, start + SLOT_LENGTH),
            ).fetchone():
                raise Rejected(reason)
        step("checked")

        # 4-6. flight first (airport_slot.flight_id is a FK, decision D5), then both slots.
        # Any failure below rolls back all of it.
        flight_id = c.execute(
            """INSERT INTO flight (aircraft_id, origin_airport_id, destination_airport_id, departure_at, arrival_at)
               VALUES (%s, %s, %s, %s, %s) RETURNING flight_id""",
            (aircraft_id, origin_airport_id, destination_airport_id, departure_at, arrival_at),
        ).fetchone()[0]
        step("flight_inserted")
        slot_ids = []
        for airport, op, start in (
            (origin_airport_id, "DEPARTURE", departure_at),
            (destination_airport_id, "ARRIVAL", arrival_at),
        ):
            slot_ids.append(c.execute(
                """INSERT INTO airport_slot (airport_id, flight_id, operation_type, slot_start, slot_end)
                   VALUES (%s, %s, %s, %s, %s) RETURNING slot_id""",
                (airport, flight_id, op, start, start + SLOT_LENGTH),
            ).fetchone()[0])
            step(f"{op.lower()}_slot_inserted")
        return {"flight_id": flight_id, "departure_slot_id": slot_ids[0], "arrival_slot_id": slot_ids[1]}

    # 7. commit all three rows together happens in run_transaction
    return run_transaction(conn, body, exclusion_reason="SLOT_CONFLICT")
