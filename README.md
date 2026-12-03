# Airplane Flight Management System (AFMS)

Proof-of-concept relational database for CS 157B (Advanced Database Systems).
It is **not** an airline application. The goal is to demonstrate concurrency
control, transaction management and recovery on PostgreSQL through two
transactions, and to measure them reproducibly.

## Objective

- `book_seat()`: concurrent passengers compete for seats on a flight.
- `schedule_flight()`: concurrent flights compete for airport arrival/departure slots.
- Compare READ COMMITTED, REPEATABLE READ and SERIALIZABLE; demonstrate row locks,
  `SELECT ... FOR UPDATE`, deadlocks, and WAL-based crash recovery.
- Report throughput, average and P95 latency, successes, rejections and integrity violations.

All concurrency and recovery behavior comes from PostgreSQL itself. No custom engine.

## Architecture

Two subsystems share the `AIRCRAFT` and `FLIGHT` tables (see `docs/er-diagram.png`).

| Subsystem | Entities | Key database guarantees |
|---|---|---|
| Passenger reservations | Passenger, Aircraft, Seat, Flight, Reservation | `UNIQUE(passenger_id, flight_id)`, `UNIQUE(flight_id, seat_id)` |
| Flight operations | Aircraft, Flight, Airport, AirportSlot | GiST exclusion constraint: no overlapping slots for the same airport and operation type; adjacent slots allowed |

Seat availability is derived (capacity minus reservations), never stored as a counter.
Where each business rule is enforced is listed in [`docs/business-rules.md`](docs/business-rules.md).

## Technology

PostgreSQL 16 (Docker Compose), Python 3.10+, psycopg 3, pytest, Git.

## Quick start

Requires Python 3.10+ and a PostgreSQL 14+ server. Docker is the easy way to get one (below); if Docker is not available, see
"Without Docker" and skip the `docker compose` line.

Note: python and python3 are interchangable 

```bash
cp .env.example .env                  # Windows PowerShell: Copy-Item .env.example .env
docker compose up -d --wait           # starts Postgres, waits until healthy

python -m venv .venv
source .venv/bin/activate             # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt

python scripts/init_db.py --reset     # applies db/*.sql in order (schema, views, checks)
python scripts/generate_data.py --reset   # synthetic dataset, ~40k rows, deterministic
python scripts/verify_integrity.py    # every rule should report OK
python -m pytest                      # smoke, schema, transaction, dashboard and experiment tests (~25 s)
```

### Without Docker

Any PostgreSQL 14+ server works. Create a database and a role, and point `DATABASE_URL` in `.env` at it:

```bash
sudo -u postgres psql -c "CREATE USER afms WITH PASSWORD 'afms' SUPERUSER;" -c "CREATE DATABASE afms OWNER afms;"   # PostgreSQL inside WSL/Linux
# DATABASE_URL=postgresql://afms:afms@localhost:5432/afms
```

If PostgreSQL is installed on Windows instead, create the database from pgAdmin or SQL Shell and use that user, password and
host in `DATABASE_URL`. The `contrib` extension `btree_gist` must be available (it is in the standard Linux and Windows
installers). `SUPERUSER` is optional, but the crash demo shows much more detail with it (see below). Then continue from
`python -m venv .venv`. Check what your server supports with `python -m experiments.recovery check`.

Useful commands (Docker only):

```bash
docker compose exec db psql -U afms -d afms   # open psql
docker compose down                           # stop (data kept in the afms_pgdata volume)
docker compose down -v                        # stop and delete all data
```

If port 5432 is taken by a local Postgres, set `POSTGRES_PORT` in `.env` and update the
port in `DATABASE_URL` to match.

## Interactive dashboard

The easiest way to run a transaction by hand. It keeps one database connection open and walks you
through each step:

```bash
python -m dashboard
```

```
Connection to DB established (afms @ localhost:5432, isolation READ COMMITTED, ...).
Will you reserve a seat (1) or schedule a flight (2)?   [3 = session settings, q = quit]
```

- **1 - Reserve a seat:** pick a passenger, then a flight that passenger is not on (with seats free of capacity),
  then a seat from the seat map. Occupied seats are shown as `XXX`.
- **2 - Schedule a flight:** pick an aircraft (its existing flights are listed), an origin and a destination,
  then a `departure_at` and `arrival_at` with the existing DEPARTURE/ARRIVAL slots at each airport on screen.
  Times are `YYYY-MM-DD HH:MM` in UTC.
- **3 - Settings:** change the isolation level and the lock modes for the rest of the session.
- Type `q` at any prompt to back out; nothing is written unless you press Enter at the final confirmation.

To see the rules enforced, choose on purpose what the lists steer you away from: an `XXX` seat, a flight the
passenger already holds (type its `flight_id`), a seat number from another aircraft (type its `seat_id`), or a
time inside an existing slot. The transaction rejects it, rolls back, and says why. The "Heads-up" lines are only
a preview; the transaction itself decides. An adjacent slot (starting exactly when another ends) is accepted.

## Concurrency experiments

Valid transactions deliberately racing for the same record, each worker on its own connection, all released
at the same instant. Three scenarios: `seat` (x passengers, one seat), `slot` (x flights, one arrival slot),
`aircraft` (x flights, one aircraft, no database constraint). Each run picks real rows from the seeded data,
runs the race, verifies the outcome and the integrity view, and deletes what it created, so it is repeatable.

```bash
python -m experiments.concurrency --scenario seat --workers 8 --isolation read-committed      # one run, per-worker detail
python -m experiments.concurrency --scenario slot --workers 8 --isolation all --trials 20     # comparison table
python -m experiments.concurrency --scenario aircraft --workers 6 --isolation all --lock all --trials 20
python -m experiments.concurrency --scenario aircraft --workers 6 --isolation serializable --retries 5
```

`--lock all` compares every lock mode (seat: none/seat/flight; slot and aircraft: none/aircraft/slots/both).
`--retries N` re-runs a transaction PostgreSQL aborted (serialization failure or deadlock), as a real client would;
rejections are never retried. The comparison table counts serialization failures and deadlocks separately.

The same thing is dashboard option **4** (it prompts for scenario, workers, isolation level, lock mode, trials).
Each loser reports *what stopped it*: the app's pre-check, a **database constraint** (the lost race), or the
PostgreSQL engine (serialization failure or deadlock). Results are real measurements from your machine, not
benchmarks; Phase 5 does proper load testing.

## Locking demos

Two transactions paused at an exact step (using the `on_step` hook) so you can watch what PostgreSQL does. The
output is a timeline plus PostgreSQL's own `pg_stat_activity` / `pg_locks` while they are stuck. Dashboard option **5**.

```bash
python -m experiments.locking blocking --lock seat --isolation read-committed   # T1 holds a lock, T2 waits, then loses
python -m experiments.locking blocking --lock none                              # no lock: T2 just races ahead
python -m experiments.locking deadlock --order compare                          # reversed lock order deadlocks, canonical does not
```

The deadlock demo uses two perfectly valid, non-conflicting flights: the deadlock comes only from the *order* in
which they take the same two airport locks. PostgreSQL notices after `deadlock_timeout` (1 s by default), aborts
one transaction, and the demo retries it. Which transaction is the victim can differ between runs.

## Crash demo: what happens to locks and the log

A client process is killed (SIGKILL) in the middle of a transaction, while it holds locks and has written rows. Dashboard
option **6**, or:

```bash
python -m experiments.recovery check                 # what this PostgreSQL lets us inspect
python -m experiments.recovery run                   # B is killed after its flight row and DEPARTURE slot
python -m experiments.recovery run --lock none --crash-at arrival_slot_inserted
```

Three transactions: **A** commits normally; **B** runs in its own process and is killed mid-transaction; **C** is a valid flight that
has to wait for B's locks. The demo shows B's locks and uncommitted rows while it is alive, what the server does the moment B
vanishes (rolls it back, releases its locks, C proceeds), and then reads the write-ahead log back: **A ends with COMMIT, B with
ABORT, C with COMMIT**.

PostgreSQL's log is redo-only, with no undo log. Committed work is protected by its COMMIT record; B's changes were logged but
never count, because rows whose transaction did not commit are simply never shown. The demo kills a *client*, so the server
survives and writes an ABORT. If the whole *server* had crashed there would be no ABORT either: crash recovery would replay A and C
from the log and treat B as aborted for lack of a COMMIT. That case is explained in the output, not demonstrated.

How much of the log is shown depends on the server, and the demo says which it used: record by record with `pg_walinspect`
(PostgreSQL 15+, superuser), else `pg_waldump` if it can read the server's `pg_wal`, else log positions and transaction status only.
Everything else (locks, rows, outcomes) works with any role.

## Performance evaluation

How do isolation level and lock mode change **throughput** and **latency** as more workers hit the database? Dashboard
option **7**, or:

```bash
python -m experiments.performance --scenario seat --workers 1,2,4,8,16 --isolation all
python -m experiments.performance --scenario schedule --workers 1,2,4,8,16 --isolation all
python -m experiments.performance --scenario schedule --workers 1,4,16 --isolation rc --lock all   # lock modes at one isolation level
```

A race always has exactly one winner, so it cannot measure throughput. This runs a *sustained* workload instead: a fixed
total of transactions (`--total`, default 800) is split across the workers, so every point does the same job and only the
parallelism changes. `--contention` (default 30%) of the requests fight over a few shared records (`--hot`, default 4);
the rest touch private records. Because every request is generated up front, the number of commits a perfect system would
make is known exactly, so a run can say how much work was *lost to aborts* (transactions PostgreSQL aborted until they
ran out of `--retries`). Each point is the median of `--reps` runs (default 3).

Each run prints a table and saves a **chart**, a CSV and a JSON in `docs/performance/` (the file name carries the scenario,
worker range, isolation levels, lock modes and contention; the chart carries the full settings). The chart has two panels
that share the x-axis (concurrent workers): **throughput** on the left (committed transactions per second, higher is better)
and **latency** on the right (p95 solid, mean dotted, log scale, lower is better), with one line per isolation level, or per
lock mode when you compare locks. Latency is measured per request from its first attempt to its final outcome, retries and
rejections included. Matplotlib is required for charts (`pip install -r requirements.txt`); `--no-chart` skips them.

Results depend on the machine (the client and the database share it), so compare shapes and ratios between lines, not
absolute numbers.

## Calling the transactions from code

Save this as a file (pasting a multi-line block into the `python` prompt needs a blank line after the
indented part, or it raises a SyntaxError):

```python
from afms.db import connect
from afms.book_seat import book_seat

with connect(isolation="SERIALIZABLE") as conn:
    result = book_seat(conn, passenger_id=1, flight_id=1, seat_id=1, lock="seat")

print(result.status, result.reason)   # COMMITTED OK | REJECTED SEAT_TAKEN | ABORTED SERIALIZATION_FAILURE
```

`schedule_flight(conn, aircraft_id, origin_id, destination_id, departure_at, arrival_at, lock=...)` works the
same way (timestamps must be timezone-aware). See `docs/business-rules.md` (D11, D12) for result and lock semantics.

## Repository layout

```
docker-compose.yml     Postgres container (named afms-db)
.env.example           Connection settings
experiments/           concurrency.py (races, dashboard 4), locking.py (lock demos, 5), recovery.py (crash and the log, 6), performance.py (throughput/latency charts, 7)
dashboard/             Interactive CLI (python -m dashboard): guided dialogues that call the transactions
db/                    SQL applied in filename order: extensions, schema, views, integrity-check view
afms/db.py             Connection helper (one independent connection per call, selectable isolation level)
afms/integrity.py      Runs the integrity-check view and reports row counts (reused by tests and experiments)
afms/tx.py             TxResult (COMMITTED / REJECTED / ABORTED) and the commit-or-rollback runner
afms/book_seat.py      Transaction 1
afms/schedule_flight.py  Transaction 2
scripts/init_db.py     Apply (or --reset and apply) db/*.sql
scripts/generate_data.py   Deterministic synthetic dataset (--seed, sizes configurable)
scripts/verify_integrity.py  Print every integrity check; exit 1 on any violation
tests/                 pytest
docs/                  ER diagram, business rules, and saved performance charts (docs/performance/)
benchmarks/results/    Experiment output (added in Phase 5)
```

## Roadmap

| Phase | Scope | Status |
|---|---|---|
| 1 | Requirements, ER review, relational schema, business rules | Done |
| 2 | SQL schema, constraints, views, synthetic data (10,000+ records) | Done |
| 3 | Python `book_seat()` and `schedule_flight()` | Done |
| 4 | Concurrency, isolation, locking, deadlock and recovery experiments | Done (the crash demo kills a client; a server crash is explained, not demonstrated) |
| 5 | Concurrent workloads, throughput/latency measurement, charts | Done |
| 6 | Report, repository cleanup, demo scenarios | Not started |
