"""Generate a static, reproducible synthetic dataset and load it with COPY.

    python scripts/generate_data.py --reset          # defaults: ~50k rows
    python scripts/generate_data.py --reset --seed 7 --passengers 20000

The same --seed and sizes always produce identical data. Flights are laid out so every
schema rule and every rule in v_integrity_check holds, and the script verifies this at
the end. Plenty of seats and airport time are deliberately left free for later workloads.
"""
import argparse
import random
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from afms.db import connect 
from afms.integrity import check, row_counts

START = datetime(2027, 1, 4, 6, 0, tzinfo=timezone.utc)
GRID = timedelta(minutes=15)
SLOT_LEN = timedelta(minutes=15)

AIRPORTS = [
    ("ATL", "Atlanta Hartsfield-Jackson"), ("LAX", "Los Angeles"), ("ORD", "Chicago O'Hare"),
    ("DFW", "Dallas/Fort Worth"), ("DEN", "Denver"), ("JFK", "New York JFK"),
    ("SFO", "San Francisco"), ("SEA", "Seattle-Tacoma"), ("LAS", "Las Vegas"),
    ("MCO", "Orlando"), ("MIA", "Miami"), ("PHX", "Phoenix Sky Harbor"),
    ("IAH", "Houston Intercontinental"), ("BOS", "Boston Logan"), ("MSP", "Minneapolis-St Paul"),
    ("DTW", "Detroit Metro"), ("PHL", "Philadelphia"), ("SJC", "San Jose"),
    ("SAN", "San Diego"), ("PDX", "Portland"),
]
CAPACITIES = {120: "Narrowbody 120", 150: "Narrowbody 150", 180: "Narrowbody 180"}  # multiples of 6 (rows A-F)
FIRST = ["Ava", "Liam", "Mia", "Noah", "Zoe", "Ethan", "Lena", "Omar", "Priya", "Diego",
         "Hana", "Marcus", "Sofia", "Kenji", "Nora", "Amir", "Chloe", "Tomas", "Ines", "Jamal"]
LAST = ["Nguyen", "Patel", "Garcia", "Kim", "Smith", "Lopez", "Chen", "Khan", "Silva", "Brown",
        "Tanaka", "Ivanov", "Okafor", "Rossi", "Haddad", "Novak", "Park", "Reyes", "Wong", "Cohen"]

TABLES = [  # (table, id column) in load order
    ("airport", "airport_id"), ("aircraft", "aircraft_id"), ("seat", "seat_id"),
    ("passenger", "passenger_id"), ("flight", "flight_id"),
    ("airport_slot", "slot_id"), ("reservation", "reservation_id"),
]


def slot_index(ts: datetime) -> int:
    return int(ts.timestamp() // GRID.total_seconds())


def build(args):
    rng = random.Random(args.seed)
    data = {t: [] for t, _ in TABLES}

    airport_ids = list(range(1, args.airports + 1))
    for i, (code, name) in zip(airport_ids, AIRPORTS):
        data["airport"].append((i, code, name))

    seats_by_aircraft, capacity_of, seat_id = {}, {}, 0
    for a in range(1, args.aircraft + 1):
        cap = rng.choice(list(CAPACITIES))
        capacity_of[a] = cap
        data["aircraft"].append((a, f"N{100 + a}AF", CAPACITIES[cap], cap))
        seats_by_aircraft[a] = []
        for row in range(1, cap // 6 + 1):
            for letter in "ABCDEF":
                seat_id += 1
                data["seat"].append((seat_id, a, f"{row}{letter}"))
                seats_by_aircraft[a].append(seat_id)

    for p in range(1, args.passengers + 1):
        first, last = rng.choice(FIRST), rng.choice(LAST)
        data["passenger"].append((p, f"{first} {last}", f"{first}.{last}{p}@example.com".lower()))

    occupied = set()  # (airport_id, operation, grid index); slots are grid-aligned
    flight_id = slot_id = 0
    for a in range(1, args.aircraft + 1):
        here = rng.choice(airport_ids)
        t = START + GRID * rng.randint(0, 24)
        for _ in range(args.flights_per_aircraft):
            dest = rng.choice([x for x in airport_ids if x != here])
            duration = GRID * rng.randint(4, 20)  # 1h to 5h
            for shift in range(200):  # slide departure later until both slots are free
                dep = t + GRID * shift
                arr = dep + duration
                k_dep = (here, "DEPARTURE", slot_index(dep))
                k_arr = (dest, "ARRIVAL", slot_index(arr))
                if k_dep not in occupied and k_arr not in occupied:
                    break
            else:
                raise RuntimeError("could not place flight; reduce size or widen airports")
            occupied.update((k_dep, k_arr))
            flight_id += 1
            data["flight"].append((flight_id, a, here, dest, dep, arr, "SCHEDULED"))
            for airport, op, start in ((here, "DEPARTURE", dep), (dest, "ARRIVAL", arr)):
                slot_id += 1
                data["airport_slot"].append((slot_id, airport, flight_id, op, start, start + SLOT_LEN))

            n = min(int(capacity_of[a] * rng.uniform(0, args.max_fill)), args.passengers)
            for pax, seat in zip(rng.sample(range(1, args.passengers + 1), n),
                                 rng.sample(seats_by_aircraft[a], n)):
                reserved_at = dep - timedelta(minutes=rng.randint(60, 60 * 24 * 30))
                data["reservation"].append((len(data["reservation"]) + 1, pax, flight_id, seat, reserved_at, "CONFIRMED"))

            t = arr + GRID * rng.randint(3, 12)  # 45-180 min turnaround
            here = dest
    return data


COLUMNS = {
    "airport": "airport_id, airport_code, name",
    "aircraft": "aircraft_id, registration, model, capacity",
    "seat": "seat_id, aircraft_id, seat_number",
    "passenger": "passenger_id, full_name, email",
    "flight": "flight_id, aircraft_id, origin_airport_id, destination_airport_id, departure_at, arrival_at, status",
    "airport_slot": "slot_id, airport_id, flight_id, operation_type, slot_start, slot_end",
    "reservation": "reservation_id, passenger_id, flight_id, seat_id, reserved_at, status",
}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seed", type=int, default=157)
    ap.add_argument("--airports", type=int, default=20)
    ap.add_argument("--aircraft", type=int, default=40)
    ap.add_argument("--passengers", type=int, default=10_000)
    ap.add_argument("--flights-per-aircraft", type=int, default=10)
    ap.add_argument("--max-fill", type=float, default=0.8, help="max fraction of seats booked per flight")
    ap.add_argument("--reset", action="store_true", help="delete existing data first")
    args = ap.parse_args()
    if not 2 <= args.airports <= len(AIRPORTS):
        sys.exit(f"--airports must be between 2 and {len(AIRPORTS)}")

    data = build(args)
    with connect() as conn:
        with conn.cursor() as cur:
            if args.reset:
                cur.execute("TRUNCATE reservation, airport_slot, flight, seat, passenger, aircraft, airport RESTART IDENTITY CASCADE")
            elif cur.execute("SELECT EXISTS (SELECT 1 FROM airport) OR EXISTS (SELECT 1 FROM passenger)").fetchone()[0]:
                sys.exit("Tables already contain data. Re-run with --reset to replace it.")
            for table, _ in TABLES:
                with cur.copy(f"COPY {table} ({COLUMNS[table]}) FROM STDIN") as copy:
                    for row in data[table]:
                        copy.write_row(row)
            for table, col in TABLES:  # explicit ids were loaded; move the sequences past them
                cur.execute(f"SELECT setval(pg_get_serial_sequence('{table}', '{col}'), (SELECT MAX({col}) FROM {table}))")
        conn.execute("ANALYZE")
        counts, results = row_counts(conn), check(conn)

    print("rows in database after load:")
    for table, _ in TABLES:
        print(f"  {table:<13}{counts[table]:>8}")
    print(f"  {'TOTAL':<13}{sum(counts.values()):>8}")
    if counts != {t: len(data[t]) for t, _ in TABLES}:
        print("ERROR: database row counts differ from the generated data")
        return 1
    bad = {k: v for k, v in results.items() if v}
    print("integrity: " + ("all checks passed" if not bad else f"VIOLATIONS {bad}"))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
