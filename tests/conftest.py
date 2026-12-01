"""Shared fixtures for transaction tests.

Concurrent tests need *committed* data visible to several connections, so they cannot use the
rollback trick from test_schema.py. Instead each test builds a small private world (airports
'Q..', aircraft 'TST...', passengers '@afms-test.invalid', all in 2030) and the fixture purges
it afterwards. The seeded dataset is never touched.
"""
import threading
from datetime import datetime, timedelta, timezone

import pytest

from afms.db import connect

T0 = datetime(2030, 1, 1, 12, 0, tzinfo=timezone.utc)

_TEST_FLIGHTS = "SELECT flight_id FROM flight WHERE aircraft_id IN (SELECT aircraft_id FROM aircraft WHERE registration LIKE 'TST%')"


def purge(conn):
    conn.execute(f"DELETE FROM reservation WHERE flight_id IN ({_TEST_FLIGHTS})")
    conn.execute(f"DELETE FROM airport_slot WHERE flight_id IN ({_TEST_FLIGHTS}) "
                 "OR airport_id IN (SELECT airport_id FROM airport WHERE airport_code LIKE 'Q__')")
    conn.execute("DELETE FROM flight WHERE aircraft_id IN (SELECT aircraft_id FROM aircraft WHERE registration LIKE 'TST%')")
    conn.execute("DELETE FROM seat WHERE aircraft_id IN (SELECT aircraft_id FROM aircraft WHERE registration LIKE 'TST%')")
    conn.execute("DELETE FROM aircraft WHERE registration LIKE 'TST%'")
    conn.execute("DELETE FROM passenger WHERE email LIKE '%@afms-test.invalid'")
    conn.execute("DELETE FROM airport WHERE airport_code LIKE 'Q__'")
    conn.commit()


class Sandbox:
    def __init__(self, conn):
        self.conn = conn
        self._airports = self._aircraft = self._passengers = 0
        self._base = self._raw_counts()

    def _one(self, sql, params=()):
        value = self.conn.execute(sql, params).fetchone()[0]
        self.conn.commit()
        return value

    def airports(self, n):
        ids = []
        for _ in range(n):
            code = "Q" + chr(65 + self._airports // 26) + chr(65 + self._airports % 26)
            self._airports += 1
            ids.append(self._one("INSERT INTO airport (airport_code, name) VALUES (%s, 'Test') RETURNING airport_id", (code,)))
        return ids

    def aircraft(self, seats=1):
        self._aircraft += 1
        a = self._one("INSERT INTO aircraft (registration, model, capacity) VALUES (%s, 'T', %s) RETURNING aircraft_id",
                      (f"TST{self._aircraft:03d}", seats))
        seat_ids = [self._one("INSERT INTO seat (aircraft_id, seat_number) VALUES (%s, %s) RETURNING seat_id", (a, f"{i}A"))
                    for i in range(1, seats + 1)]
        return a, seat_ids

    def passengers(self, n):
        ids = []
        for _ in range(n):
            self._passengers += 1
            ids.append(self._one("INSERT INTO passenger (full_name, email) VALUES ('P', %s) RETURNING passenger_id",
                                 (f"t{self._passengers}@afms-test.invalid",)))
        return ids

    def flight(self, aircraft, origin, dest, dep=T0, hours=2):
        """Raw committed flight (no slots), for book_seat tests."""
        return self._one("""INSERT INTO flight (aircraft_id, origin_airport_id, destination_airport_id, departure_at, arrival_at)
                            VALUES (%s,%s,%s,%s,%s) RETURNING flight_id""",
                         (aircraft, origin, dest, dep, dep + timedelta(hours=hours)))

    def _raw_counts(self):
        row = self.conn.execute("SELECT (SELECT COUNT(*) FROM flight), (SELECT COUNT(*) FROM airport_slot), "
                                "(SELECT COUNT(*) FROM reservation)").fetchone()
        self.conn.rollback()
        return row

    def counts(self):
        """(flights, slots, reservations) added since this sandbox was created."""
        return tuple(now - base for now, base in zip(self._raw_counts(), self._base))


@pytest.fixture
def sb():
    conn = connect()
    purge(conn)  # in case a previous run crashed
    yield Sandbox(conn)
    conn.rollback()
    purge(conn)
    conn.close()


def run_concurrently(n, job, isolation="READ COMMITTED"):
    """Run job(conn, i) in n threads, each on its own connection, released together by a barrier."""
    barrier = threading.Barrier(n)
    results = [None] * n

    def worker(i):
        conn = connect(isolation=isolation)
        try:
            barrier.wait(timeout=15)
            results[i] = job(conn, i)
        except BaseException as e:  # surfaced to the test thread below
            results[i] = e
        finally:
            conn.close()

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    errors = [r for r in results if isinstance(r, BaseException) or r is None]
    assert not errors, f"worker raised or hung: {errors}"
    return results
