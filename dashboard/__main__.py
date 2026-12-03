"""Interactive dashboard:  python -m dashboard

Guided dialogues that end in a real book_seat() or schedule_flight() call on one persistent
connection. Type q at any prompt to go back (and q at the main menu to quit).
"""
import sys

import psycopg

from dashboard.flows import reserve_seat, schedule_new_flight
from dashboard.lab import concurrency_experiment, crash_demo, locking_demo, performance_run
from dashboard.session import ISOLATIONS, Session
from dashboard.ui import Back, ask
from afms.book_seat import LOCK_MODES as SEAT_LOCKS
from afms.schedule_flight import LOCK_MODES as AIRCRAFT_LOCKS


def settings(s: Session) -> None:
    print("\nSession settings (a new connection is opened when the isolation level changes)")
    for name, options, current in (("isolation level", ISOLATIONS, s.isolation),
                                   ("book_seat lock", list(SEAT_LOCKS), s.seat_lock),
                                   ("schedule_flight lock", list(AIRCRAFT_LOCKS), s.aircraft_lock)):
        print(f"\n  {name} (current: {current})")
        for i, option in enumerate(options, 1):
            print(f"    {i}) {option}")
        pick = ask("  choose a number, or press Enter to keep the current one: ")
        if pick.isdigit() and 1 <= int(pick) <= len(options):
            chosen = options[int(pick) - 1]
            if name == "isolation level":
                s.isolation = chosen
            elif name == "book_seat lock":
                s.seat_lock = chosen
            else:
                s.aircraft_lock = chosen
    s.reconnect()
    print(f"\nConnection re-established: {s.describe()}")


def main() -> int:
    s = Session()
    try:
        s.reconnect()
        counts = s.conn.execute("SELECT (SELECT COUNT(*) FROM flight), (SELECT COUNT(*) FROM passenger)").fetchone()
        s.conn.rollback()
    except (psycopg.OperationalError, RuntimeError) as e:
        print(f"Could not connect to the database:\n  {e}\nIs Postgres up (docker compose up -d --wait) and .env present?")
        return 1
    except psycopg.errors.UndefinedTable:
        print("The schema is missing. Run: python scripts/init_db.py --reset && python scripts/generate_data.py --reset")
        return 1
    if counts[0] == 0 or counts[1] == 0:
        print("The database is empty. Run: python scripts/generate_data.py --reset")
        return 1

    print(f"\nConnection to DB established ({s.describe()}).")
    try:
        while True:
            print("\nWill you reserve a seat (1) or schedule a flight (2)?   [3 = session settings, 4 = concurrency experiments, 5 = locking demos, 6 = crash & the log, 7 = performance, q = quit]")
            try:
                choice = ask("> ")
            except Back:
                break
            action = {"1": reserve_seat, "2": schedule_new_flight, "3": settings, "4": concurrency_experiment, "5": locking_demo, "6": crash_demo, "7": performance_run}.get(choice)
            if action is None:
                print("Please type 1, 2, 3, 4, 5, 6, 7 or q.")
                continue
            try:
                action(s)
            except Back:
                print("\nCancelled. Nothing was changed.")
            except psycopg.Error as e:
                print(f"\nDatabase error: {e}\n(The transaction was rolled back.)")
                s.reconnect()
    except (EOFError, KeyboardInterrupt):
        print()
    finally:
        s.close()
    print("Connection closed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
