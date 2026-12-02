"""Concurrency-control experiments: VALID transactions racing for the same record.

Every worker is a legitimate request that would succeed if it ran alone. They differ only in that
they all want the same thing at the same instant, so whatever stops them is concurrency control.

  seat      x passengers each call book_seat() for the SAME seat on the SAME flight.
  slot      x flights (one aircraft each) all try to land in the SAME arrival slot.
  aircraft  x flights try to use the SAME aircraft in overlapping windows (airports uncontended).

Each run picks real rows from the seeded database, runs the race, verifies the outcome, runs the
integrity view, and then deletes what it created so the dataset is unchanged and runs repeat.

    python -m experiments.concurrency --scenario seat --workers 8 --isolation all
    python -m experiments.concurrency --scenario aircraft --workers 6 --isolation all --trials 20
"""
import argparse
import dataclasses
import math
import random
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Callable

from afms.book_seat import LOCK_MODES as SEAT_LOCKS, book_seat
from afms.db import ISOLATION_LEVELS, connect
from afms.integrity import check, row_counts
from afms.schedule_flight import LOCK_MODES as FLIGHT_LOCKS, schedule_flight
from afms.tx import ABORTED, COMMITTED, CONSTRAINT, PRECHECK, REJECTED, TxResult
from experiments.harness import format_table, run_workers

SOURCE_TEXT = {PRECHECK: "app pre-check", CONSTRAINT: "DATABASE CONSTRAINT", "ENGINE": "PostgreSQL engine", "": "-"}


class ExperimentError(Exception):
    """The seeded data cannot support the requested experiment."""


@dataclass
class Check:
    name: str
    passed: bool
    detail: str = ""


@dataclass
class Plan:
    setup_lines: list[str]
    labels: list[str]
    job: Callable
    verify: Callable
    cleanup: Callable


@dataclass
class RunReport:
    scenario: str
    title: str
    isolation: str
    lock: str
    workers: int
    seed: int
    setup_lines: list[str]
    labels: list[str]
    outcomes: list[tuple[TxResult, float]]
    retries: int
    checks: list[Check]
    violations: dict[str, int]
    wall_ms: float

    @property
    def committed(self) -> int:
        return sum(r.status == COMMITTED for r, _ in self.outcomes)

    @property
    def passed(self) -> bool:
        return all(c.passed for c in self.checks) and not self.violations


# ------------------------------------------------------------------ scenario planners

def _fmt(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M")


def _free_window_start(ctl) -> datetime:
    """Noon on the day after the last scheduled time in the database: nothing exists there."""
    latest = ctl.execute("SELECT GREATEST((SELECT MAX(arrival_at) FROM flight), (SELECT MAX(slot_end) FROM airport_slot))").fetchone()[0]
    latest = latest or datetime(2027, 2, 1, tzinfo=timezone.utc)
    return (latest.astimezone(timezone.utc) + timedelta(days=1)).replace(hour=12, minute=0, second=0, microsecond=0)


def _ids(ctl, sql, params=()):
    return [r[0] for r in ctl.execute(sql, params).fetchall()]


def pick_seat_contest(ctl, n, rng) -> dict:
    """A flight with a free seat plus n distinct passengers who hold nothing on it: n valid bookers."""
    flights = _ids(ctl, "SELECT flight_id FROM v_flight_seat_availability WHERE seats_available > 0 ORDER BY flight_id")
    if not flights:
        raise ExperimentError("no flight has a free seat")
    flight_id = rng.choice(flights)
    seat_id, seat_number = rng.choice(ctl.execute(
        "SELECT seat_id, seat_number FROM v_flight_open_seats WHERE flight_id = %s ORDER BY seat_id", (flight_id,)).fetchall())
    free = _ids(ctl, """SELECT p.passenger_id FROM passenger p WHERE NOT EXISTS
                        (SELECT 1 FROM reservation r WHERE r.flight_id = %s AND r.passenger_id = p.passenger_id)
                        ORDER BY p.passenger_id""", (flight_id,))
    if len(free) < n:
        raise ExperimentError(f"only {len(free)} passengers are free on flight {flight_id}")
    route, dep = ctl.execute("""SELECT o.airport_code || ' -> ' || d.airport_code, f.departure_at FROM flight f
                                JOIN airport o ON o.airport_id = f.origin_airport_id
                                JOIN airport d ON d.airport_id = f.destination_airport_id WHERE f.flight_id = %s""", (flight_id,)).fetchone()
    return dict(flight_id=flight_id, seat_id=seat_id, seat_number=seat_number, pax=rng.sample(free, n), route=route, dep=dep)


def _plan_seat(ctl, n, rng, lock) -> Plan:
    contest = pick_seat_contest(ctl, n, rng)
    flight_id, seat_id, seat_number = contest["flight_id"], contest["seat_id"], contest["seat_number"]
    pax, route, dep = contest["pax"], contest["route"], contest["dep"]

    def verify(ctl, outcomes):
        winners = [i for i, (r, _) in enumerate(outcomes) if r.ok]
        rows = ctl.execute("SELECT reservation_id, passenger_id FROM reservation WHERE flight_id = %s AND seat_id = %s",
                           (flight_id, seat_id)).fetchall()
        held = ctl.execute("SELECT COUNT(*) FROM reservation WHERE flight_id = %s AND passenger_id = ANY(%s)", (flight_id, pax)).fetchone()[0]
        checks = [Check("exactly one transaction committed", len(winners) == 1, f"{len(winners)} committed, {n - len(winners)} did not"),
                  Check("exactly one reservation row exists for this flight and seat", len(rows) == 1, f"{len(rows)} row(s)")]
        if len(winners) == 1 and len(rows) == 1:
            told = outcomes[winners[0]][0].data["reservation_id"]
            checks.append(Check("the stored row is the one the winner was told about", rows[0] == (told, pax[winners[0]]),
                                f"database: reservation_id {rows[0][0]} for passenger {rows[0][1]};  worker {winners[0]} was told: "
                                f"reservation_id {told} for passenger {pax[winners[0]]}"))
        else:
            checks.append(Check("the stored row is the one the winner was told about", False, "no single winner to compare"))
        checks.append(Check("losers left nothing behind", held == len(winners), f"{held} reservation(s) exist among the {n} contenders: only the winner's"))
        return checks

    def cleanup(ctl):
        ctl.execute("DELETE FROM reservation WHERE flight_id = %s AND passenger_id = ANY(%s)", (flight_id, pax))

    return Plan(
        [f"Flight {flight_id} ({route}, departs {_fmt(dep)}), seat {seat_number} (seat_id {seat_id}), currently free.",
         f"{n} valid passengers, each with their own connection, all call book_seat() for this one seat at the same instant."],
        [f"passenger {p}" for p in pax], lambda c, i: book_seat(c, pax[i], flight_id, seat_id, lock=lock), verify, cleanup)


def _airport_pair(ctl, rng):
    airports = ctl.execute("SELECT airport_id, airport_code FROM airport ORDER BY airport_id").fetchall()
    return rng.sample(airports, 2)


def _delete_flights(ctl, aircraft, since):
    ids = _ids(ctl, "SELECT flight_id FROM flight WHERE aircraft_id = ANY(%s) AND departure_at >= %s", (aircraft, since))
    ctl.execute("DELETE FROM airport_slot WHERE flight_id = ANY(%s)", (ids,))
    ctl.execute("DELETE FROM flight WHERE flight_id = ANY(%s)", (ids,))


def _plan_slot(ctl, n, rng, lock) -> Plan:
    pool = _ids(ctl, "SELECT aircraft_id FROM aircraft ORDER BY aircraft_id")
    if len(pool) < n:
        raise ExperimentError(f"only {len(pool)} aircraft exist; need {n}")
    aircraft = rng.sample(pool, n)
    (o, ocode), (d, dcode) = _airport_pair(ctl, rng)
    arrival = _free_window_start(ctl) + timedelta(hours=6)
    deps = [arrival - timedelta(hours=3, minutes=15 * i) for i in range(n)]   # distinct, adjacent departure slots

    def verify(ctl, outcomes):
        winners = [i for i, (r, _) in enumerate(outcomes) if r.ok]
        slots = ctl.execute("SELECT slot_id, flight_id FROM airport_slot WHERE airport_id = %s AND operation_type = 'ARRIVAL' AND slot_start = %s",
                            (d, arrival)).fetchall()
        flights = _ids(ctl, "SELECT flight_id FROM flight WHERE aircraft_id = ANY(%s) AND arrival_at = %s", (aircraft, arrival))
        checks = [Check("exactly one transaction committed", len(winners) == 1, f"{len(winners)} committed, {n - len(winners)} did not"),
                  Check("exactly one ARRIVAL slot occupies the contested interval", len(slots) == 1, f"{len(slots)} slot(s)"),
                  Check("exactly one flight was created for the contenders", len(flights) == 1, f"{len(flights)} flight(s)")]
        if len(winners) == 1 and len(slots) == 1:
            won = outcomes[winners[0]][0].data["flight_id"]
            checks.append(Check("the slot belongs to the winner's flight", slots[0][1] == won, f"slot is held by flight {slots[0][1]}; winner was told flight {won}"))
        else:
            checks.append(Check("the slot belongs to the winner's flight", False, "no single winner to compare"))
        return checks

    return Plan(
        [f"All {n} flights arrive at {dcode} at {_fmt(arrival)} UTC (ARRIVAL slot {_fmt(arrival)}-{_fmt(arrival + timedelta(minutes=15))}).",
         f"Each uses its own aircraft and departs {ocode} at a different time, so the ARRIVAL slot is the only thing they fight over.",
         f"{n} valid schedule_flight() calls, each on its own connection, released at the same instant."],
        [f"aircraft {a}" for a in aircraft], lambda c, i: schedule_flight(c, aircraft[i], o, d, deps[i], arrival, lock=lock),
        verify, lambda ctl: _delete_flights(ctl, aircraft, deps[-1]))


def _plan_aircraft(ctl, n, rng, lock) -> Plan:
    aircraft = rng.choice(_ids(ctl, "SELECT aircraft_id FROM aircraft ORDER BY aircraft_id"))
    (o, ocode), (d, dcode) = _airport_pair(ctl, rng)
    start = _free_window_start(ctl)
    deps = [start + timedelta(minutes=15 * i) for i in range(n)]
    arrs = [t + timedelta(hours=4) for t in deps]               # all windows overlap; airport slots all distinct

    def verify(ctl, outcomes):
        committed = sum(r.ok for r, _ in outcomes)
        flights = _ids(ctl, "SELECT flight_id FROM flight WHERE aircraft_id = %s AND departure_at >= %s", (aircraft, start))
        return [Check("exactly one transaction committed", committed == 1, f"{committed} committed, {n - committed} did not"),
                Check("the aircraft is on exactly one flight in this window", len(flights) == 1,
                      f"{len(flights)} flight(s) now overlap on aircraft {aircraft}")]

    return Plan(
        [f"Aircraft {aircraft}: {n} flights {ocode} -> {dcode}, starting 15 minutes apart from {_fmt(start)} UTC, each lasting 4 hours.",
         "Their time windows all overlap, but every airport slot is distinct: only the aircraft is contended.",
         "Unlike seats and slots, NO database constraint protects this rule; only the transaction logic, lock mode and isolation level do."],
        [f"flight #{i + 1}" for i in range(n)], lambda c, i: schedule_flight(c, aircraft, o, d, deps[i], arrs[i], lock=lock),
        verify, lambda ctl: _delete_flights(ctl, [aircraft], start))


@dataclass(frozen=True)
class Scenario:
    key: str
    title: str
    short: str
    locks: tuple
    planner: Callable


SCENARIOS = {
    "seat": Scenario("seat", "Same seat, many passengers", "x passengers book the same seat on the same flight", SEAT_LOCKS, _plan_seat),
    "slot": Scenario("slot", "Same arrival slot, many flights", "x flights try to land in the same 15-minute arrival slot", FLIGHT_LOCKS, _plan_slot),
    "aircraft": Scenario("aircraft", "Same aircraft, many flights", "x flights try to use the same aircraft at overlapping times (no DB constraint)", FLIGHT_LOCKS, _plan_aircraft),
}


# ------------------------------------------------------------------ running

def _with_retries(job: Callable, retries: int) -> Callable:
    """Re-run a transaction that PostgreSQL aborted (serialization failure or deadlock), as a real client would.
    Rejections are never retried: they are deterministic. Records how many attempts it took."""
    if not retries:
        return job

    def wrapped(conn, i):
        attempts = 0
        while True:
            attempts += 1
            result = job(conn, i)
            if result.status != ABORTED or attempts > retries:
                return dataclasses.replace(result, data={**result.data, "attempts": attempts})
    return wrapped


def run_once(scenario: str, workers: int, isolation: str, lock: str = "none", seed: int = 157, retries: int = 0) -> RunReport:
    spec = SCENARIOS[scenario]
    if lock not in spec.locks:
        raise ValueError(f"lock must be one of {spec.locks} for scenario '{scenario}'")
    if isolation not in ISOLATION_LEVELS:
        raise ValueError(f"isolation must be one of {list(ISOLATION_LEVELS)}")
    if not 2 <= workers <= 40:
        raise ValueError("workers must be between 2 and 40")
    if not 0 <= retries <= 10:
        raise ValueError("retries must be between 0 and 10")
    ctl = connect(autocommit=True)
    plan = None
    try:
        before_counts, before_violations = row_counts(ctl), check(ctl)
        plan = spec.planner(ctl, workers, random.Random(seed), lock)
        started = time.perf_counter()
        outcomes = run_workers(workers, _with_retries(plan.job, retries), isolation)
        wall = (time.perf_counter() - started) * 1000
        checks = plan.verify(ctl, outcomes)
        after = check(ctl)
        violations = {k: v - before_violations.get(k, 0) for k, v in after.items() if v > before_violations.get(k, 0)}
    finally:
        if plan:
            plan.cleanup(ctl)
    restored = row_counts(ctl) == before_counts
    ctl.close()
    checks.append(Check("database restored to its state before the run", restored))
    return RunReport(scenario, spec.title, isolation, lock, workers, seed, plan.setup_lines, plan.labels, outcomes, retries, checks, violations, wall)


def summarize(reports: list[RunReport]) -> dict:
    results = [r for rep in reports for r, _ in rep.outcomes]
    lat = sorted(ms for rep in reports for _, ms in rep.outcomes)
    p95 = lat[max(0, math.ceil(0.95 * len(lat)) - 1)]
    return {
        "isolation": reports[0].isolation, "lock": reports[0].lock, "trials": len(reports),
        "retries": reports[0].retries, "workers": reports[0].workers,
        "passed": sum(r.passed for r in reports), "violated": sum(bool(r.violations) for r in reports),
        "committed": sum(r.status == COMMITTED for r in results),
        "precheck": sum(r.source == PRECHECK for r in results), "constraint": sum(r.source == CONSTRAINT for r in results),
        "aborted": sum(r.status == ABORTED for r in results),
        "serialization": sum(r.reason == "SERIALIZATION_FAILURE" for r in results),
        "deadlock": sum(r.reason == "DEADLOCK" for r in results),
        "attempts": sum(r.data.get("attempts", 1) for r in results), "mean_ms": sum(lat) / len(lat), "p95_ms": p95,
    }


# ------------------------------------------------------------------ presentation

def format_report(rep: RunReport) -> list[str]:
    lines = ["", "=" * 78, f"CONCURRENCY EXPERIMENT: {rep.title}, {rep.workers} simultaneous transactions",
             f"Isolation level: {rep.isolation}    Lock mode: {rep.lock}    Retries: {rep.retries}    Seed: {rep.seed}", "=" * 78, "", "Setup"]
    lines += [f"  {s}" for s in rep.setup_lines]
    lines += ["", f"Outcome of each worker (all {rep.workers} released together, {rep.wall_ms:.0f} ms until the last one finished)"]
    rows = []
    for i, ((res, ms), label) in enumerate(zip(rep.outcomes, rep.labels)):
        ident = next((f"{k.replace('_id', '')} {v}" for k, v in res.data.items() if k in ("reservation_id", "flight_id")), "")
        row = (i, label, res.status, res.reason if not res.ok else "", SOURCE_TEXT.get(res.source, res.source), ident, f"{ms:.1f}")
        rows.append(row + ((res.data.get("attempts", 1),) if rep.retries else ()))
    lines += format_table(["worker", "request", "outcome", "reason", "stopped by", "created", "ms"] + (["tries"] if rep.retries else []), rows)
    lines += ["", "Verification"]
    for c in rep.checks:
        lines.append(f"  [{'PASS' if c.passed else 'FAIL'}] {c.name}" + (f"  ({c.detail})" if c.detail else ""))
    if rep.violations:
        lines.append("")
        lines.append("Integrity view: VIOLATIONS INTRODUCED BY THIS RUN")
        lines += [f"  [FAIL] {name}: {n}" for name, n in rep.violations.items()]
    else:
        lines += ["", "Integrity view: all 6 rules hold (0 violations)"]
    lines += ["", "RESULT: " + ("the database stayed correct." if rep.passed else "INVARIANTS WERE VIOLATED. See the FAIL lines above.")]
    return lines


def format_comparison(summaries: list[dict], scenario: str) -> list[str]:
    lines = ["", "=" * 78, f"COMPARISON: {SCENARIOS[scenario].title}", "=" * 78]
    rows = [(s["isolation"], s["lock"], s["trials"], f"{s['passed']}/{s['trials']}", s["violated"], s["committed"],
             s["precheck"], s["constraint"], s["serialization"], s["deadlock"], f"{s['mean_ms']:.1f}", f"{s['p95_ms']:.1f}") for s in summaries]
    lines += format_table(["isolation", "lock", "trials", "trials correct", "trials w/ violation", "committed",
                           "rejected: pre-check", "rejected: DB constraint", "aborted: serialization", "aborted: deadlock",
                           "mean ms", "p95 ms"], rows)
    if any(s["retries"] for s in summaries):
        lines += ["", "  Retries were on: 'aborted' columns count transactions still aborted after their last allowed retry;",
                  "  'attempts' per transaction: " + ", ".join(f"{s['isolation']}/{s['lock']}={s['attempts'] / (s['trials'] * s['workers']):.2f}" for s in summaries)]
    lines += ["", "  'trials correct' = exactly one winner, every verification passed, and no integrity violation.",
              "  Latencies are per transaction on this machine and are not a benchmark (Phase 5 does that properly)."]
    return lines


def run_experiment(scenario: str, workers: int, isolations: list[str], locks: list[str] | None = None, trials: int = 1,
                   seed: int = 157, out: Callable[[str], None] = print, retries: int = 0) -> list[dict]:
    """Run every (isolation, lock) combination `trials` times. One trial prints the full report per combination;
    several print a comparison table."""
    locks = locks or ["none"]
    summaries = []
    for isolation in isolations:
        for lock in locks:
            reports = []
            for t in range(trials):
                rep = run_once(scenario, workers, isolation, lock, seed + t, retries)
                reports.append(rep)
                if trials == 1:
                    for line in format_report(rep):
                        out(line)
            summaries.append(summarize(reports))
    if trials > 1 or len(summaries) > 1:
        for line in format_comparison(summaries, scenario):
            out(line)
    return summaries


NAMES = {"read-committed": "READ COMMITTED", "repeatable-read": "REPEATABLE READ", "serializable": "SERIALIZABLE"}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scenario", choices=list(SCENARIOS), required=True)
    ap.add_argument("--workers", type=int, default=8, help="simultaneous transactions/connections (2-40)")
    ap.add_argument("--isolation", choices=[*NAMES, "all"], default="read-committed")
    ap.add_argument("--lock", default="none", help="seat scenario: none|seat|flight; others: none|aircraft|slots|both; 'all' tries every mode")
    ap.add_argument("--trials", type=int, default=1, help="repeat each configuration this many times (seed, seed+1, ...)")
    ap.add_argument("--retries", type=int, default=0, help="re-run a transaction PostgreSQL aborted, up to this many times")
    ap.add_argument("--seed", type=int, default=157)
    args = ap.parse_args(argv)
    isolations = list(NAMES.values()) if args.isolation == "all" else [NAMES[args.isolation]]
    locks = list(SCENARIOS[args.scenario].locks) if args.lock == "all" else [args.lock]
    try:
        run_experiment(args.scenario, args.workers, isolations, locks, args.trials, args.seed, retries=args.retries)
    except (ExperimentError, ValueError) as e:
        print(f"error: {e}")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
