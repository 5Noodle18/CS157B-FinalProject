# Business Rules and Enforcement

Source: `er-diagram.png` and the project specification.
This file records *where* each rule is enforced and the interpretation decisions made
while reviewing the diagram. Items marked **Decision** were agreed with the project owner.

## Rules and enforcement points

| # | Rule | Enforced by |
|---|---|---|
| R1 | An aircraft owns many seats; seat numbers are unique per aircraft | FK `seat.aircraft_id`, `UNIQUE(aircraft_id, seat_number)` |
| R2 | A flight has one aircraft, one origin and one destination airport | FKs on `flight`; `CHECK(origin <> destination)`; `CHECK(arrival_at > departure_at)` |
| R3 | A passenger has at most one reservation per flight | `UNIQUE(passenger_id, flight_id)` |
| R4 | A seat is reserved at most once per flight | `UNIQUE(flight_id, seat_id)` |
| R5 | A reserved seat belongs to the flight's aircraft | `book_seat()` (not expressible as a plain FK) |
| R6 | Each scheduled flight has one DEPARTURE slot (origin) and one ARRIVAL slot (destination) | `UNIQUE(flight_id, operation_type)` for "at most one of each"; atomicity of `schedule_flight()` for "both or neither" |
| R7 | A slot's airport matches the flight's origin (DEPARTURE) or destination (ARRIVAL) | `schedule_flight()` |
| R8 | Slots are 15 minutes and `slot_start < slot_end` | `CHECK` constraints |
| R9 | Slots for the same airport and operation type never overlap; adjacent slots are allowed | GiST exclusion constraint on `(airport_id, operation_type, tstzrange(slot_start, slot_end, '[)'))` |
| R10 | Seats available is derived, not stored | View (capacity minus reservations) |
| R11 | An aircraft cannot be on two overlapping flights | `schedule_flight()` (see decision D2) |

## Decisions

- **D1. No cancellations.** Reservations are never cancelled in the PoC, so
  `UNIQUE(flight_id, seat_id)` can be a plain constraint. `reservation.status` is kept
  per the diagram but has a single meaningful value.
- **D2. Aircraft availability** means "no other flight for this aircraft overlaps in time".
  The model does not track aircraft location.
- **D3. Application-level consistency.** Rules R5, R7 and R11 are enforced inside the
  transaction functions, not by triggers or composite keys. A direct SQL INSERT could
  bypass them. This is acceptable because the PoC's only write path is the two transactions.
- **D4. GiST exclusion constraint** (requires `btree_gist`, enabled in `db/000_extensions.sql`).
- **D5. Insert order in `schedule_flight()`:** flight first, then both slots, in one
  transaction. `airport_slot.flight_id` is a FK, so the flight row must exist first.
  Atomicity is unchanged: any failure rolls back all three rows.
- **D6. Timestamps** are `TIMESTAMPTZ`, not `TIMESTAMP`.
- **D7. Seat generation:** `aircraft.capacity` is kept per the diagram; seed data generates
  exactly that many seat rows per aircraft so the two cannot drift.

