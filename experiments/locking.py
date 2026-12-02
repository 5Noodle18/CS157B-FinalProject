"""Locking demonstrations: watch a lock wait happen, and reproduce a deadlock on demand.

Both use the transactions' on_step hook to pause one transaction at an exact step while it holds
its locks, so the interleaving is deterministic and every state can be inspected in PostgreSQL's
own views (pg_stat_activity, pg_locks).

    python -m experiments.locking blocking --lock seat --isolation read-committed
    python -m experiments.locking deadlock --order compare
"""
import argparse
import random
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import timedelta

from afms.book_seat import LOCK_MODES as SEAT_LOCKS, book_seat
from afms.db import ISOLATION_LEVELS, connect
from afms.integrity import row_counts
from afms.schedule_flight import schedule_flight
from afms.tx import ABORTED, COMMITTED, CONSTRAINT, PRECHECK, TxResult
from experiments.concurrency import (SOURCE_TEXT, Check, ExperimentError, _airport_pair, _delete_flights, _fmt,
                                     _free_window_start, _ids, pick_seat_contest)
from experiments.harness import format_table


class Timeline:
    """Thread-safe event log with millisecond offsets."""

    def __init__(self):
        self._t0 = time.perf_counter()
        self._rows: list[tuple[float, str, str]] = []
        self._mutex = threading.Lock()

    def now(self) -> float:
        return (time.perf_counter() - self._t0) * 1000

    def add(self, who: str, text: str) -> None:
        with self._mutex:
            self._rows.append((self.now(), who, text))

    def lines(self) -> list[str]:
        return [f"  +{t:7.0f} ms  {who:<4} {text}" for t, who, text in sorted(self._rows)]


class Gate:
    """A pause point: the transaction announces it arrived, then waits until the demo releases it."""

    def __init__(self):
        self.reached = threading.Event()
        self.go = threading.Event()

    def pause(self, timeout: float = 30) -> None:
        self.reached.set()
        if not self.go.wait(timeout):
            raise TimeoutError("demo gate was never released")


@dataclass
class DemoReport:
    title: str
    isolation: str
    setup_lines: list[str]
    timeline: list[str]
    snapshot: list[str]
    results: dict[str, TxResult]
    notes: list[str]
    checks: list[Check]
    extra: dict = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return all(c.passed for c in self.checks)


def _wait_until(predicate, timeout: float, interval: float = 0.02) -> bool:
    end = time.time() + timeout
    while time.time() < end:
        if predicate():
            return True
        time.sleep(interval)
    return False


def _waiting_on_lock(ctl, pid: int) -> bool:
    row = ctl.execute("SELECT wait_event_type FROM pg_stat_activity WHERE pid = %s", (pid,)).fetchone()
    return bool(row and row[0] == "Lock")


def _lock_snapshot(ctl, names: dict[int, str]) -> list[str]:
    """What PostgreSQL itself says about these backends right now."""
    pids = list(names)
    lines = []
    for pid, state, wtype, wevent, blockers, query in ctl.execute(
            r"""SELECT pid, state, wait_event_type, wait_event, pg_blocking_pids(pid),
                       left(regexp_replace(query, '\s+', ' ', 'g'), 64)
                FROM pg_stat_activity WHERE pid = ANY(%s) ORDER BY pid""", (pids,)).fetchall():
        if wtype == "Lock":
            who = ", ".join(names.get(b, f"pid {b}") for b in blockers)
            lines.append(f"{names[pid]} (pid {pid}): WAITING for a lock ({wtype}/{wevent}), blocked by {who}")
        else:
            lines.append(f"{names[pid]} (pid {pid}): not waiting (state: {state})")
        lines.append(f"    last statement: {query}")
    lock_rows = ctl.execute("""SELECT pid, locktype, mode, granted FROM pg_locks
                               WHERE pid = ANY(%s) AND locktype IN ('transactionid', 'advisory', 'tuple')
                               ORDER BY pid, granted DESC, locktype""", (pids,)).fetchall()
    if lock_rows:
        lines.append("pg_locks (locks that matter here):")
        lines += format_table(["who", "locktype", "mode", "granted"], [(names[p], t, m, g) for p, t, m, g in lock_rows], indent="    ")
    return lines


def _format_demo(rep: DemoReport) -> list[str]:
    lines = ["", "=" * 78, f"LOCKING DEMO: {rep.title}", f"Isolation level: {rep.isolation}", "=" * 78, "", "Setup"]
    lines += [f"  {s}" for s in rep.setup_lines]
    lines += ["", "Timeline"] + rep.timeline
    if rep.snapshot:
        lines += ["", "PostgreSQL's view while the transactions were stuck"] + [f"  {s}" for s in rep.snapshot]
    lines += ["", "Final outcomes"]
    lines += format_table(["transaction", "outcome", "reason", "stopped by"],
                          [(k, r.status, r.reason if not r.ok else "", SOURCE_TEXT.get(r.source, r.source)) for k, r in rep.results.items()])
    if rep.notes:
        lines += [""] + [f"  {n}" for n in rep.notes]
    lines += ["", "Verification"]
    lines += [f"  [{'PASS' if c.passed else 'FAIL'}] {c.name}" + (f"  ({c.detail})" if c.detail else "") for c in rep.checks]
    lines += ["", "RESULT: " + ("as expected." if rep.passed else "UNEXPECTED OUTCOME. See the FAIL lines above.")]
    return lines


# ------------------------------------------------------------------ demo 1: a lock wait

def run_blocking_demo(lock: str = "seat", isolation: str = "READ COMMITTED", seed: int = 157) -> DemoReport:
    """T1 starts booking a seat and pauses holding its locks; T2 wants the same seat."""
    if lock not in SEAT_LOCKS:
        raise ValueError(f"lock must be one of {SEAT_LOCKS}")
    if isolation not in ISOLATION_LEVELS:
        raise ValueError(f"isolation must be one of {list(ISOLATION_LEVELS)}")
    ctl = connect(autocommit=True)
    c1 = c2 = None
    contest = None
    try:
        before = row_counts(ctl)
        contest = pick_seat_contest(ctl, 2, random.Random(seed))
        flight, seat, (p1, p2) = contest["flight_id"], contest["seat_id"], contest["pax"]
        c1, c2 = connect(isolation=isolation), connect(isolation=isolation)
        pid1, pid2 = c1.info.backend_pid, c2.info.backend_pid
        names = {pid1: "T1", pid2: "T2"}
        tl, gate, results = Timeline(), Gate(), {}

        def hook(who):
            def on_step(step):
                tl.add(who, f"step '{step}' done")
                if who == "T1" and step == "locked":
                    tl.add("T1", "PAUSES here, still inside its transaction, holding whatever it locked")
                    gate.pause()
            return on_step

        def run(who, conn, passenger):
            tl.add(who, f"BEGIN: book_seat(passenger {passenger}, flight {flight}, seat {seat}, lock={lock})")
            try:
                results[who] = book_seat(conn, passenger, flight, seat, lock=lock, on_step=hook(who))
                r = results[who]
                tl.add(who, f"finished: {r.status}" + (f" ({r.reason}, stopped by {SOURCE_TEXT.get(r.source, r.source)})" if not r.ok else ""))
            except BaseException as e:
                results[who] = e

        t1 = threading.Thread(target=run, args=("T1", c1, p1))
        t1.start()
        if not gate.reached.wait(15):
            raise RuntimeError("T1 never reached its pause point")
        t2 = threading.Thread(target=run, args=("T2", c2, p2))
        t2.start()
        _wait_until(lambda: _waiting_on_lock(ctl, pid2) or not t2.is_alive(), 3.0)
        blocked = _waiting_on_lock(ctl, pid2)
        snapshot = []
        if blocked:
            tl.add("T2", "is BLOCKED: waiting for a lock that T1 holds")
            snapshot = _lock_snapshot(ctl, names)
        else:
            tl.add("T2", "was NOT blocked (T1 holds no lock), so T2 raced straight ahead")
        tl.add("T1", "is released and continues")
        gate.go.set()
        t1.join(30)
        t2.join(30)
        for who in ("T1", "T2"):
            if isinstance(results.get(who), BaseException):
                raise results[who]

        rows = ctl.execute("SELECT reservation_id, passenger_id FROM reservation WHERE flight_id = %s AND seat_id = %s", (flight, seat)).fetchall()
        winner = next((w for w in ("T1", "T2") if results[w].ok), None)
        checks = [Check("exactly one reservation exists for this flight and seat", len(rows) == 1, f"{len(rows)} row(s)"),
                  Check("the stored row is the one the winner was told about",
                        winner is not None and len(rows) == 1 and rows[0][0] == results[winner].data["reservation_id"],
                        f"winner: {winner}")]
        if lock != "none":
            checks.append(Check("T2 waited for T1's lock instead of racing it", blocked))
            checks.append(Check("T1, which held the lock first, won", results["T1"].ok))
        else:
            checks.append(Check("with no lock, T2 was not made to wait", not blocked))
        notes = []
        r2 = results["T2"]
        if blocked and not r2.ok:
            if r2.source == PRECHECK:
                notes.append("T2 woke up after T1 committed and its pre-check saw T1's reservation: each statement under READ COMMITTED reads a fresh snapshot.")
            elif r2.source == CONSTRAINT:
                notes.append("T2 woke up with a snapshot older than T1's commit, so its pre-check missed the reservation and the database's UNIQUE constraint caught it instead.")
        if not blocked:
            notes.append("Without a lock nothing stops the two from overlapping; correctness then rests entirely on the pre-check and the UNIQUE constraint.")
    finally:
        try:
            if contest:
                ctl.execute("DELETE FROM reservation WHERE flight_id = %s AND passenger_id = ANY(%s)", (contest["flight_id"], contest["pax"]))
        finally:
            for c in (c1, c2):
                if c is not None:
                    c.close()
    checks.append(Check("database restored to its state before the run", row_counts(ctl) == before))
    ctl.close()
    setup = [f"Flight {flight} ({contest['route']}, departs {_fmt(contest['dep'])}), seat {contest['seat_number']} (seat_id {seat}), free.",
             f"T1 = passenger {p1}, T2 = passenger {p2}: both valid, same seat. T1 is held at the step right after it takes its locks (lock mode: {lock})."]
    return DemoReport(f"one transaction waits for another (book_seat, lock={lock})", isolation, setup, tl.lines(), snapshot,
                      results, notes, checks, {"blocked": blocked})


# ------------------------------------------------------------------ demo 2: a deadlock

def run_deadlock_demo(order: str = "reversed", isolation: str = "READ COMMITTED", seed: int = 157, retry: bool = True) -> DemoReport:
    """Two VALID flights that do not conflict at all lock the same two airport resources.
    order='canonical': T2 takes them in the same order as T1 (no cycle possible).
    order='reversed' : T2 takes them in the opposite order (a cycle: deadlock)."""
    if order not in ("canonical", "reversed"):
        raise ValueError("order must be 'canonical' or 'reversed'")
    if isolation not in ISOLATION_LEVELS:
        raise ValueError(f"isolation must be one of {list(ISOLATION_LEVELS)}")
    rng = random.Random(seed)
    ctl = connect(autocommit=True)
    c1 = c2 = None
    aircraft = None
    try:
        before = row_counts(ctl)
        pool = _ids(ctl, "SELECT aircraft_id FROM aircraft ORDER BY aircraft_id")
        if len(pool) < 2:
            raise ExperimentError("need at least 2 aircraft")
        aircraft = rng.sample(pool, 2)
        (o, ocode), (d, dcode) = _airport_pair(ctl, rng)
        base = _free_window_start(ctl)
        plans = {"T1": (aircraft[0], base, base + timedelta(hours=3), "canonical"),
                 "T2": (aircraft[1], base + timedelta(hours=1), base + timedelta(hours=4), order)}
        timeout_text = ctl.execute("SHOW deadlock_timeout").fetchone()[0]
        c1, c2 = connect(isolation=isolation), connect(isolation=isolation)
        conns = {"T1": c1, "T2": c2}
        names = {c1.info.backend_pid: "T1", c2.info.backend_pid: "T2"}
        tl, gates, results = Timeline(), {"T1": Gate(), "T2": Gate()}, {}

        def hook(who):
            def on_step(step):
                tl.add(who, f"step '{step}' done")
                if step == "slot_locked_1":
                    if not gates[who].go.is_set():
                        tl.add(who, "holds its FIRST airport lock and PAUSES (before asking for the second)")
                    gates[who].pause()
            return on_step

        def run(who):
            ac, dep, arr, ordr = plans[who]
            tl.add(who, f"BEGIN: schedule_flight(aircraft {ac}, {ocode}->{dcode}, {_fmt(dep)}, lock=slots, lock_order={ordr})")
            try:
                results[who] = schedule_flight(conns[who], ac, o, d, dep, arr, lock="slots", lock_order=ordr, on_step=hook(who))
                r = results[who]
                tl.add(who, f"finished: {r.status}" + (f" ({r.reason})" if not r.ok else ""))
            except BaseException as e:
                results[who] = e

        t1 = threading.Thread(target=run, args=("T1",))
        t1.start()
        if not gates["T1"].reached.wait(15):
            raise RuntimeError("T1 never reached its pause point")
        t2 = threading.Thread(target=run, args=("T2",))
        t2.start()
        _wait_until(lambda: gates["T2"].reached.is_set() or _waiting_on_lock(ctl, c2.info.backend_pid), 3.0)
        if gates["T2"].reached.is_set():
            tl.add("DEMO", "both transactions now hold one airport lock each")
        else:
            tl.add("T2", "is BLOCKED asking for the very lock T1 already holds (it could not even take a first lock)")
        released_at = tl.now()
        tl.add("DEMO", "releasing both")
        for g in gates.values():
            g.go.set()
        snapshot = []
        if gates["T2"].reached.is_set():
            _wait_until(lambda: _waiting_on_lock(ctl, c1.info.backend_pid) and _waiting_on_lock(ctl, c2.info.backend_pid), 3.0)
            snapshot = _lock_snapshot(ctl, names)
        t1.join(30)
        t2.join(30)
        for who in ("T1", "T2"):
            if isinstance(results.get(who), BaseException):
                raise results[who]

        victim = next((w for w in ("T1", "T2") if results[w].reason == "DEADLOCK"), None)
        detected_after = None
        if victim:
            detected_after = tl.now() - released_at
            ac, dep, arr, _ = plans[victim]
            tl.add("DEMO", f"PostgreSQL detected a deadlock and aborted {victim}; the other can now finish")
            if retry:
                tl.add(victim, "RETRIES in a new transaction with the canonical order")
                results[f"{victim} retry"] = schedule_flight(conns[victim], ac, o, d, dep, arr, lock="slots")
                r = results[f"{victim} retry"]
                tl.add(victim, f"retry finished: {r.status}" + (f" ({r.reason})" if not r.ok else ""))

        flights = _ids(ctl, "SELECT flight_id FROM flight WHERE aircraft_id = ANY(%s) AND departure_at >= %s", (aircraft, base))
        deadlocks = sum(r.reason == "DEADLOCK" for r in results.values())
        if order == "reversed":
            checks = [Check("PostgreSQL detected the cycle and aborted exactly one transaction", deadlocks == 1, f"{deadlocks} deadlock victim(s)"),
                      Check("the other transaction committed", sum(results[w].ok for w in ("T1", "T2")) == 1)]
            notes = [f"Neither flight conflicts with the other: they are valid and non-overlapping. The deadlock comes only from lock ORDER.",
                     f"PostgreSQL waited deadlock_timeout ({timeout_text}) before checking for the cycle, so the victim sat blocked about that long"
                     + (f" ({detected_after:.0f} ms measured)." if detected_after else ".")]
        else:
            checks = [Check("no deadlock: both transactions took the locks in the same order", deadlocks == 0, f"{deadlocks} deadlock victim(s)"),
                      Check("both transactions committed (T2 simply waited for T1)", all(results[w].ok for w in ("T1", "T2")))]
            notes = ["Locking in one global order (airport_id, then operation) makes a wait cycle impossible. This is mitigation by design."]
        checks.append(Check("both flights exist in the end" + (" (the victim's retry succeeded)" if victim and retry else ""),
                            len(flights) == (2 if (retry or not victim) else 1), f"{len(flights)} flight(s)"))
    finally:
        try:
            if aircraft:
                _delete_flights(ctl, aircraft, base)
        finally:
            for c in (c1, c2):
                if c is not None:
                    c.close()
    checks.append(Check("database restored to its state before the run", row_counts(ctl) == before))
    ctl.close()
    setup = [f"Two valid flights {ocode} -> {dcode} on different aircraft ({aircraft[0]} and {aircraft[1]}), one hour apart: they do not conflict.",
             "Both use lock=slots: before checking anything, each takes an advisory lock on (origin, DEPARTURE) and (destination, ARRIVAL).",
             f"T1 takes them in canonical order. T2 takes them in {order.upper()} order."]
    return DemoReport(f"deadlock vs lock ordering (schedule_flight, T2 order: {order})", isolation, setup, tl.lines(), snapshot,
                      results, notes, checks, {"order": order, "detected_after_ms": detected_after})


# ------------------------------------------------------------------ CLI

NAMES = {"read-committed": "READ COMMITTED", "repeatable-read": "REPEATABLE READ", "serializable": "SERIALIZABLE"}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="demo", required=True)
    b = sub.add_parser("blocking", help="watch one transaction wait for another's lock")
    b.add_argument("--lock", choices=SEAT_LOCKS, default="seat")
    b.add_argument("--isolation", choices=list(NAMES), default="read-committed")
    b.add_argument("--seed", type=int, default=157)
    d = sub.add_parser("deadlock", help="reproduce a deadlock with reversed lock order, then avoid it")
    d.add_argument("--order", choices=["reversed", "canonical", "compare"], default="compare")
    d.add_argument("--isolation", choices=list(NAMES), default="read-committed")
    d.add_argument("--seed", type=int, default=157)
    args = ap.parse_args(argv)
    try:
        if args.demo == "blocking":
            reports = [run_blocking_demo(args.lock, NAMES[args.isolation], args.seed)]
        else:
            orders = ["reversed", "canonical"] if args.order == "compare" else [args.order]
            reports = [run_deadlock_demo(o, NAMES[args.isolation], args.seed) for o in orders]
    except (ExperimentError, ValueError) as e:
        print(f"error: {e}")
        return 2
    for rep in reports:
        print("\n".join(_format_demo(rep)))
    return 0


format_demo = _format_demo

if __name__ == "__main__":
    sys.exit(main())
