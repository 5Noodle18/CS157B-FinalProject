"""The two guided dialogues. Each ends by calling the real transaction function."""
from afms.book_seat import book_seat
from afms.schedule_flight import schedule_flight
from afms.tx import COMMITTED, REJECTED

from dashboard import queries as q
from dashboard.session import Session
from dashboard.ui import ask, fmt, parse_utc, render_seat_map, table

BOOK_MESSAGES = {
    "PASSENGER_NOT_FOUND": "No such passenger.",
    "FLIGHT_NOT_FOUND": "No such flight.",
    "SEAT_NOT_FOUND": "No such seat.",
    "SEAT_NOT_ON_AIRCRAFT": "That seat belongs to a different aircraft than the one flying this flight.",
    "SEAT_TAKEN": "That seat is already reserved on this flight.",
    "DUPLICATE_RESERVATION": "This passenger already has a reservation on this flight.",
}
SCHEDULE_MESSAGES = {
    "SAME_AIRPORT": "Origin and destination must differ.",
    "INVALID_TIMES": "Arrival must be after departure.",
    "AIRCRAFT_NOT_FOUND": "No such aircraft.",
    "AIRPORT_NOT_FOUND": "No such airport.",
    "AIRCRAFT_UNAVAILABLE": "This aircraft already has a flight overlapping that time window.",
    "DEPARTURE_SLOT_TAKEN": "The origin airport already has a departure in that 15-minute window.",
    "ARRIVAL_SLOT_TAKEN": "The destination airport already has an arrival in that 15-minute window.",
    "SLOT_CONFLICT": "Another transaction took the slot after the checks passed; the database constraint caught it.",
}
ABORT_MESSAGES = {
    "SERIALIZATION_FAILURE": "PostgreSQL aborted this transaction to preserve isolation. Nothing was written; it is safe to retry.",
    "DEADLOCK": "PostgreSQL aborted this transaction to break a deadlock. Nothing was written; it is safe to retry.",
}


def _report(result, messages) -> None:
    print()
    if result.status == COMMITTED:
        print("  RESULT: COMMITTED")
        return
    text = messages.get(result.reason) or ABORT_MESSAGES.get(result.reason, "")
    kind = "REJECTED" if result.status == REJECTED else "ABORTED"
    print(f"  RESULT: {kind} - {result.reason}")
    print(f"  {text}")
    print("  The transaction was rolled back; the database is unchanged.")


def _confirm(call: str) -> None:
    print(f"\nReady to run:  {call}")
    ask("Press Enter to run it, or q to cancel: ")


# ---------------------------------------------------------------- reserve a seat

def reserve_seat(s: Session) -> None:
    passenger_id = _choose_passenger(s)
    flight_id = _choose_flight(s, passenger_id)
    seat_id = _choose_seat(s, flight_id)
    _confirm(f"book_seat(passenger_id={passenger_id}, flight_id={flight_id}, seat_id={seat_id}, lock='{s.seat_lock}')")
    result = book_seat(s.conn, passenger_id, flight_id, seat_id, lock=s.seat_lock)
    _report(result, BOOK_MESSAGES)
    if result.ok:
        free, capacity = q.seats_free(s.conn, flight_id)
        print(f"  reservation_id {result.data['reservation_id']} created. Flight {flight_id} now has {free} of {capacity} seats free.")


def _choose_passenger(s: Session) -> int:
    print("\nStep 1 of 3 - choose a passenger")
    rows, show = q.sample_passengers(s.conn), True
    while True:
        if show:
            table(["passenger_id", "name", "email", "reservations"], rows)
        show = True
        answer = ask("passenger_id, text to search name/email, or r for a new random sample: ")
        if answer.lower() == "r":
            rows = q.sample_passengers(s.conn)
        elif answer.isdigit():
            p = q.get_passenger(s.conn, int(answer))
            if p:
                print(f"  -> {p[1]} (passenger_id {p[0]})")
                return p[0]
            print(f"  No passenger with id {answer}.")
            show = False
        else:
            found = q.search_passengers(s.conn, answer)
            if found:
                rows = found
            else:
                print("  No passenger matches that.")
                show = False


def _choose_flight(s: Session, passenger_id: int) -> int:
    print("\nStep 2 of 3 - choose a flight (only flights this passenger has NO reservation on are listed)")
    print("  Tip: you may also type any flight_id, e.g. one the passenger already holds, to see the rule enforced.")
    rows, show = q.sample_flights_without_reservation(s.conn, passenger_id), True
    while True:
        if show:
            table(["flight_id", "route", "departs (UTC)", "aircraft", "seats free"],
                  [(f, route, fmt(dep), reg, f"{free} of {cap}") for f, route, dep, reg, free, cap in rows])
        show = True
        answer = ask("flight_id, or r for a new random sample: ")
        if answer.lower() == "r":
            rows = q.sample_flights_without_reservation(s.conn, passenger_id)
        elif answer.isdigit() and (f := q.get_flight(s.conn, int(answer))):
            print(f"  -> flight {f[0]}  {f[1]}  departs {fmt(f[2])}  aircraft {f[3]}")
            held = q.passenger_holds_seat_on(s.conn, passenger_id, f[0])
            if held:
                print(f"  Note: this passenger already holds seat {held[0]} on this flight, so book_seat should reject.")
            return f[0]
        else:
            print("  No such flight." if answer.isdigit() else "  Please type a flight_id or r.")
            show = False


def _choose_seat(s: Session, flight_id: int) -> int:
    seats = q.seat_map(s.conn, flight_id)
    by_number = {number: (sid, occupied) for sid, number, occupied in seats}
    ids = {sid for sid, _, _ in seats}
    taken = sum(occupied for _, _, occupied in seats)
    print(f"\nStep 3 of 3 - choose a seat on flight {flight_id}   ({taken} occupied of {len(seats)}; XXX = occupied)")
    print("  Tip: picking an XXX seat, or a seat_id from another aircraft, shows the rule being enforced.\n")
    for line in render_seat_map(seats):
        print("  " + line)
    print()
    while True:
        answer = ask("seat number (e.g. 12C) or seat_id: ").upper()
        if answer in by_number:
            sid, occupied = by_number[answer]
            print(f"  -> seat {answer} (seat_id {sid})" + ("  [currently occupied]" if occupied else ""))
            return sid
        if answer.isdigit():
            sid = int(answer)
            if sid not in ids:
                print(f"  -> seat_id {sid} is not on this flight's aircraft, so book_seat should reject.")
            return sid
        print("  Not a seat on this flight. Try a number from the map (like 12C) or a numeric seat_id.")


# ---------------------------------------------------------------- schedule a flight

def schedule_new_flight(s: Session) -> None:
    aircraft_id = _choose_aircraft(s)
    origin = _choose_airport(s, "Leaving from", show_list=True)
    destination = _choose_airport(s, "Going to", show_list=False)
    departure_at = _choose_time(s, "DEPARTURE", origin, "departure_at")
    arrival_at = _choose_time(s, "ARRIVAL", destination, "arrival_at")

    clash = q.overlapping_flight(s.conn, aircraft_id, departure_at, arrival_at)
    if clash:
        print(f"  Heads-up: this aircraft already has flight {clash[0]} ({fmt(clash[1])} to {fmt(clash[2])}) in that window.")
    _confirm(f"schedule_flight(aircraft_id={aircraft_id}, origin={origin[1]}, destination={destination[1]}, "
             f"departure_at={fmt(departure_at)}Z, arrival_at={fmt(arrival_at)}Z, lock='{s.aircraft_lock}')")
    result = schedule_flight(s.conn, aircraft_id, origin[0], destination[0], departure_at, arrival_at, lock=s.aircraft_lock)
    _report(result, SCHEDULE_MESSAGES)
    if result.ok:
        d = result.data
        print(f"  flight_id {d['flight_id']} created with slots {d['departure_slot_id']} (departure) and {d['arrival_slot_id']} (arrival):")
        table(["slot", "airport", "start (UTC)", "end (UTC)"],
              [(op, code, fmt(a), fmt(b)) for op, code, a, b in q.flight_with_slots(s.conn, d["flight_id"])])


def _choose_aircraft(s: Session) -> int:
    print("\nStep 1 of 5 - choose an aircraft")
    rows, show = q.sample_aircraft(s.conn), True
    while True:
        if show:
            table(["aircraft_id", "registration", "model", "seats", "flights", "last arrival (UTC)", "last at"],
                  [(i, reg, model, cap, n, fmt(t) if t else "-", code or "-") for i, reg, model, cap, n, t, code in rows])
        show = True
        answer = ask("aircraft_id, or r for a new random sample: ")
        if answer.lower() == "r":
            rows = q.sample_aircraft(s.conn)
        elif answer.isdigit() and (a := q.get_aircraft(s.conn, int(answer))):
            flights = q.aircraft_flights(s.conn, a[0])
            print(f"  -> {a[1]} ({a[2]}, {a[3]} seats). Its existing flights:")
            if flights:
                table(["flight_id", "route", "departs (UTC)", "arrives (UTC)"], [(f, r, fmt(d), fmt(a_)) for f, r, d, a_ in flights])
            else:
                print("     none")
            return a[0]
        else:
            print("  No such aircraft." if answer.isdigit() else "  Please type an aircraft_id or r.")
            show = False


def _choose_airport(s: Session, label: str, show_list: bool):
    print(f"\n{'Step 2 of 5 - ' if show_list else 'Step 3 of 5 - '}{label.lower()}")
    if show_list:
        table(["airport_id", "code", "name"], q.list_airports(s.conn))
    while True:
        answer = ask(f"{label} (airport code like SJC, or airport_id): ")
        airport = q.find_airport(s.conn, answer)
        if airport:
            print(f"  -> {airport[1]}  {airport[2]}")
            return airport
        print("  No such airport.")


def _choose_time(s: Session, operation: str, airport, field: str):
    step = "4 of 5" if operation == "DEPARTURE" else "5 of 5"
    slots, total = q.slots_at(s.conn, airport[0], operation)
    print(f"\nStep {step} - {field}. Existing {operation} slots at {airport[1]} (each lasts 15 minutes, times in UTC):")
    if slots:
        table(["start", "end", "flight_id"], [(fmt(a), fmt(b), f) for a, b, f in slots])
        if total > len(slots):
            print(f"  ... and {total - len(slots)} more")
    else:
        print("  none")
    span = q.schedule_span(s.conn)
    if span and span[0]:
        print(f"  Scheduled flights run from {fmt(span[0])} to {fmt(span[1])}. Pick a time outside an existing slot to succeed,")
        print("  or inside one to watch the exclusion constraint's rule get enforced. Adjacent slots (starting at an end time) are allowed.")
    while True:
        when = parse_utc(ask(f"{field} as YYYY-MM-DD HH:MM (UTC): "))
        if when is None:
            print("  Could not read that. Example: 2027-01-05 14:30")
            continue
        clash = q.overlapping_slot(s.conn, airport[0], operation, when)
        if clash:
            print(f"  Heads-up: overlaps the {operation} slot of flight {clash[0]} at {fmt(clash[1])}, so schedule_flight should reject.")
        return when
