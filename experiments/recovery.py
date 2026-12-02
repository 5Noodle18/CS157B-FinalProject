"""A transaction dies mid-flight (its client process is killed with SIGKILL). What happens to its
locks and rows, and what does the write-ahead log say?

    python -m experiments.recovery check            # what this PostgreSQL lets us inspect
    python -m experiments.recovery run              # the demo
    python -m experiments.recovery run --lock none --crash-at flight_inserted

Three transactions, in order:
  A  a normal flight that commits.
  B  a flight whose client process is killed after some of its rows are written, while it holds locks.
  C  a valid flight that has to wait for B's locks, then proceeds once the server cleans B up.
Then the log between the start and the end is read back, per transaction.

How much of the log can be shown depends on the server: PostgreSQL 15+ with the pg_walinspect extension
(superuser) lists every record; otherwise pg_waldump is tried; otherwise the demo falls back to log
positions and transaction status, and says so.
"""
import argparse
import glob
import json
import queue
import random
import re
import shutil
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

import psycopg

from afms.db import connect
from afms.integrity import row_counts
from afms.schedule_flight import LOCK_MODES, schedule_flight
from experiments.concurrency import Check, ExperimentError, _airport_pair, _delete_flights, _free_window_start, _ids
from experiments.harness import format_table
from experiments.locking import Timeline, _wait_until, _waiting_on_lock

ROOT = Path(__file__).resolve().parent.parent
CRASH_STEPS = ("flight_inserted", "departure_slot_inserted", "arrival_slot_inserted")
XID_MASK = 0xFFFFFFFF
INFOMASK_BITS = [(0x0100, "XMIN_COMMITTED"), (0x0200, "XMIN_INVALID (xmin known to be aborted)"),
                 (0x0400, "XMAX_COMMITTED"), (0x0800, "XMAX_INVALID")]


# ------------------------------------------------------------------ what can this server show us?

@dataclass
class Capabilities:
    version: str
    version_num: int
    superuser: bool
    walinspect: bool
    pageinspect: bool
    waldump: str | None
    notes: list[str] = field(default_factory=list)


def _find_waldump() -> str | None:
    found = shutil.which("pg_waldump")
    if found:
        return found
    candidates = sorted(glob.glob("/usr/lib/postgresql/*/bin/pg_waldump"), reverse=True)
    return candidates[0] if candidates else None


def probe(ctl) -> Capabilities:
    version = ctl.execute("SHOW server_version").fetchone()[0]
    vnum = int(ctl.execute("SHOW server_version_num").fetchone()[0])
    superuser = ctl.execute("SELECT rolsuper FROM pg_roles WHERE rolname = current_user").fetchone()[0]
    notes: list[str] = []

    def extension(name: str, min_version: int = 0) -> bool:
        if vnum < min_version:
            notes.append(f"{name} needs PostgreSQL {min_version // 10000} or newer (this server is {version}).")
            return False
        try:
            ctl.execute(f"CREATE EXTENSION IF NOT EXISTS {name}")
            return True
        except psycopg.Error as e:
            notes.append(f"{name} is not usable: {str(e).splitlines()[0]}")
            return False

    walinspect = extension("pg_walinspect", 150000)
    if walinspect and not ctl.execute("SELECT has_function_privilege(current_user, 'pg_get_wal_records_info(pg_lsn, pg_lsn)', 'EXECUTE')").fetchone()[0]:
        notes.append("pg_walinspect is installed but this database role may not call it (it needs a superuser or membership in pg_read_server_files).")
        walinspect = False
    pageinspect = extension("pageinspect")
    if pageinspect:
        try:   # the raw page functions check for superuser internally, so only a real call proves it
            ctl.execute("SELECT 1 FROM heap_page_items(get_raw_page('flight', 0)) LIMIT 1").fetchall()
        except psycopg.Error as e:
            notes.append(f"pageinspect is installed but cannot be used by this role: {str(e).splitlines()[0]}")
            pageinspect = False
    return Capabilities(version, vnum, superuser, walinspect, pageinspect, _find_waldump(), notes)


def describe(caps: Capabilities) -> list[str]:
    yes = lambda b: "yes" if b else "no"
    lines = [f"PostgreSQL {caps.version}   superuser: {yes(caps.superuser)}",
             f"  read every WAL record with pg_walinspect : {yes(caps.walinspect)}",
             f"  see raw row headers with pageinspect      : {yes(caps.pageinspect)}",
             f"  pg_waldump command-line tool found         : {caps.waldump or 'no'}"]
    lines += [f"  note: {n}" for n in caps.notes]
    if not (caps.walinspect and caps.pageinspect):
        lines.append("  Everything still runs; it just shows less. To unlock the detail, connect as a superuser (e.g. the 'postgres' user in")
        lines.append("  DATABASE_URL); on PostgreSQL 15+ the log listing also works for members of the pg_read_server_files role.")
    return lines


# ------------------------------------------------------------------ reading the log

LogRow = tuple  # (lsn, xid, resource manager, record type, bytes, detail)


def _read_walinspect(ctl, start: str, end: str, xids: list[int]) -> list[LogRow]:
    rows = ctl.execute("""SELECT start_lsn::text, xid::text::bigint, resource_manager, record_type, record_length, description
                          FROM pg_get_wal_records_info(%s::pg_lsn, %s::pg_lsn)
                          WHERE xid::text::bigint = ANY(%s) ORDER BY start_lsn""", (start, end, xids)).fetchall()
    return [tuple(r) for r in rows]


_WALDUMP_LINE = re.compile(r"rmgr: (\S+)\s+len \(rec/tot\):\s*\d+/\s*(\d+), tx:\s*(\d+), lsn: (\S+), prev \S+, desc: (.*)")


def _read_waldump(ctl, binary: str, start: str, end: str, xids: list[int]) -> list[LogRow]:
    data_dir = ctl.execute("SHOW data_directory").fetchone()[0]
    out = subprocess.run([binary, "-p", f"{data_dir}/pg_wal", "-s", start, "-e", end],
                         capture_output=True, text=True, timeout=60)
    if out.returncode != 0 and not out.stdout:
        raise RuntimeError(out.stderr.strip().splitlines()[-1] if out.stderr.strip() else "pg_waldump failed")
    rows = []
    for line in out.stdout.splitlines():
        m = _WALDUMP_LINE.match(line)
        if m and int(m[3]) in xids:
            desc = m[5].split(", blkref")[0]
            rows.append((m[4], int(m[3]), m[1], desc.split()[0] if desc else "", int(m[2]), " ".join(desc.split()[1:])))
    return sorted(rows)


def read_log(ctl, caps: Capabilities, tier: str, start: str, end: str, xids: list[int]):
    """Returns (rows, source description, notes). rows is None when the log cannot be listed."""
    notes: list[str] = []
    if tier in ("auto", "walinspect") and caps.walinspect:
        try:
            return _read_walinspect(ctl, start, end, xids), "pg_walinspect", notes
        except psycopg.Error as e:
            notes.append(f"pg_walinspect failed: {str(e).splitlines()[0]}")
    if tier in ("auto", "waldump") and caps.waldump:
        try:
            return _read_waldump(ctl, caps.waldump, start, end, xids), "pg_waldump", notes
        except (RuntimeError, OSError, subprocess.SubprocessError, psycopg.Error) as e:
            notes.append(f"pg_waldump could not read the log files: {str(e).splitlines()[0]}")
            try:
                data_dir = ctl.execute("SHOW data_directory").fetchone()[0]
                notes.append(f"To read the raw log yourself: sudo -u postgres {caps.waldump} -p {data_dir}/pg_wal -s {start} -e {end}")
            except psycopg.Error:
                notes.append("Reading the raw log with pg_waldump needs file access to the server's pg_wal directory (run it as the postgres OS user).")
    return None, "unavailable", notes


def _flush_wal(ctl) -> None:
    """Push everything logged so far to durable storage so it can be read back. A COMMIT forces a flush, but an
    ABORT does not, and a bare transaction id writes nothing to flush. A *transactional* logical message makes the
    implicit transaction write WAL, so its COMMIT flushes everything before it. (A non-transactional message is
    inserted but not flushed on PostgreSQL 16, and pg_switch_wal wastes a whole 16 MB segment per call.)"""
    try:
        ctl.execute("SELECT pg_logical_emit_message(true, 'afms', 'flush')")
    except psycopg.Error:
        pass


# ------------------------------------------------------------------ inspecting a dead transaction's footprint

def _backend_state(ctl, pid: int):
    return ctl.execute("SELECT state, wait_event_type, wait_event FROM pg_stat_activity WHERE pid = %s", (pid,)).fetchone()


def _held_locks(ctl, pid: int) -> list[tuple]:
    rows = ctl.execute("""
        SELECT l.locktype, c.relname, l.mode, l.granted, l.classid, l.objid
        FROM pg_locks l LEFT JOIN pg_class c ON c.oid = l.relation
        WHERE l.pid = %s AND l.locktype IN ('relation', 'transactionid', 'advisory', 'tuple')
          AND (l.locktype <> 'relation' OR c.relkind = 'r')
        ORDER BY l.locktype, c.relname""", (pid,)).fetchall()
    out = []
    for locktype, rel, mode, granted, classid, objid in rows:
        what = rel if locktype == "relation" else (f"airport {classid} / {'DEPARTURE' if objid == 1 else 'ARRIVAL'}" if locktype == "advisory" else "")
        out.append((locktype, what, mode, granted))
    index_locks = ctl.execute("""SELECT COUNT(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
                                 WHERE l.pid = %s AND l.locktype = 'relation' AND c.relkind = 'i'""", (pid,)).fetchone()[0]
    if index_locks:
        out.append(("relation", f"({index_locks} index locks, not listed)", "RowExclusiveLock", True))
    return out


def _tuple_header(ctl, table: str, ctid: str):
    m = re.fullmatch(r"\((\d+),(\d+)\)", ctid)
    try:
        row = _tuple_row(ctl, table, m)
    except psycopg.Error:
        return f"{table} row {ctid}: row header unavailable to this role"
    if not row:
        return None
    if row[2] is None:   # the server's page cleanup already reclaimed the dead row version
        return f"{table} row {ctid}: already reclaimed by the server's page cleanup (no tuple left on the page)"
    flags = [name for bit, name in INFOMASK_BITS if row[2] & bit] or ["no hint bits set"]
    return f"{table} row {ctid}: xmin={row[0]} xmax={row[1]}  flags: {', '.join(flags)}"


def _tuple_row(ctl, table, m):
    return ctl.execute("SELECT t_xmin::text::bigint, t_xmax::text::bigint, t_infomask FROM heap_page_items(get_raw_page(%s, %s)) WHERE lp = %s",
                      (table, int(m[1]), int(m[2]))).fetchone()


def _status(ctl, txid: int) -> str:
    try:
        return ctl.execute("SELECT txid_status(%s)", (txid,)).fetchone()[0] or "unknown (too old)"
    except psycopg.Error:
        return "unknown"


# ------------------------------------------------------------------ the doomed child process

def _child_main(payload: str) -> None:
    """Runs in its own process: starts a schedule_flight, stops at the chosen step still holding its
    locks and uncommitted rows, tells the parent, and sleeps until it is killed."""
    cfg = json.loads(payload)
    conn = connect()

    def hook(step: str) -> None:
        if step != cfg["crash_at"]:
            return
        txid, pid, lsn = conn.execute("SELECT txid_current(), pg_backend_pid(), pg_current_wal_insert_lsn()::text").fetchone()
        flight = conn.execute("SELECT flight_id, ctid::text FROM flight WHERE aircraft_id = %s ORDER BY flight_id DESC LIMIT 1",
                              (cfg["aircraft"],)).fetchone()
        slots = conn.execute("SELECT slot_id, operation_type, ctid::text FROM airport_slot WHERE flight_id = %s ORDER BY slot_id", (flight[0],)).fetchall()
        print("READY " + json.dumps({"pid": pid, "txid": txid, "lsn": lsn, "flight_id": flight[0], "flight_ctid": flight[1],
                                     "slots": [list(s) for s in slots]}), flush=True)
        time.sleep(600)

    schedule_flight(conn, cfg["aircraft"], cfg["origin"], cfg["destination"], datetime.fromisoformat(cfg["dep"]),
                    datetime.fromisoformat(cfg["arr"]), lock=cfg["lock"], on_step=hook)


def _spawn_child(cfg: dict):
    proc = subprocess.Popen([sys.executable, "-m", "experiments.recovery", "_child", json.dumps(cfg)], cwd=ROOT,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    lines: "queue.Queue[str]" = queue.Queue()
    threading.Thread(target=lambda: [lines.put(line) for line in proc.stdout], daemon=True).start()
    deadline = time.time() + 20
    while time.time() < deadline:
        try:
            line = lines.get(timeout=0.2)
            if line.startswith("READY "):
                return proc, json.loads(line[6:])
        except queue.Empty:
            if proc.poll() is not None:
                raise RuntimeError("child process exited early: " + (proc.stderr.read() or "").strip()[-400:])
    proc.kill()
    raise RuntimeError("child process never reached its crash point")


# ------------------------------------------------------------------ the demo

@dataclass
class CrashReport:
    lines: list[str]
    checks: list[Check]
    extra: dict = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return all(c.passed for c in self.checks)


def run_crash_demo(lock: str = "both", crash_at: str = "departure_slot_inserted", seed: int = 157, log_tier: str = "auto") -> CrashReport:
    if lock not in LOCK_MODES:
        raise ValueError(f"lock must be one of {LOCK_MODES}")
    if crash_at not in CRASH_STEPS:
        raise ValueError(f"crash_at must be one of {CRASH_STEPS}")
    if log_tier not in ("auto", "walinspect", "waldump", "none"):
        raise ValueError("log_tier must be auto, walinspect, waldump or none")
    ctl = connect(autocommit=True)
    proc = None
    cA = cC = None
    aircraft: list[int] = []
    base = None
    try:
        before_counts = row_counts(ctl)
        caps = probe(ctl)
        rng = random.Random(seed)
        pool = _ids(ctl, "SELECT aircraft_id FROM aircraft ORDER BY aircraft_id")
        if len(pool) < 2:
            raise ExperimentError("need at least 2 aircraft")
        aircraft = rng.sample(pool, 2)
        a_for_bc, a_for_a = aircraft
        (o, ocode), (d, dcode) = _airport_pair(ctl, rng)
        base = _free_window_start(ctl)
        tl = Timeline()
        lsn_start = ctl.execute("SELECT pg_current_wal_insert_lsn()::text").fetchone()[0]

        # --- A: an ordinary committed transaction
        cA = connect()
        txid_a: list[int] = []
        tl.add("A", f"BEGIN schedule_flight(aircraft {a_for_a}, {ocode}->{dcode}) ... will commit normally")
        res_a = schedule_flight(cA, a_for_a, o, d, base + timedelta(hours=12), base + timedelta(hours=15), lock="none",
                                on_step=lambda s: txid_a.append(cA.execute("SELECT txid_current()").fetchone()[0]) if s == "arrival_slot_inserted" else None)
        tl.add("A", f"COMMIT ({res_a.status})")
        cA.close()
        cA = None
        lsn_after_a = ctl.execute("SELECT pg_current_wal_insert_lsn()::text").fetchone()[0]

        # --- B: a separate process that will be killed
        cfg = dict(aircraft=a_for_bc, origin=o, destination=d, dep=base.isoformat(), arr=(base + timedelta(hours=3)).isoformat(),
                   lock=lock, crash_at=crash_at)
        tl.add("B", f"separate process starts schedule_flight(aircraft {a_for_bc}, lock={lock}) and stops after step '{crash_at}'")
        proc, info = _spawn_child(cfg)
        pid_b, txid_b = info["pid"], info["txid"]
        tl.add("B", f"is now INSIDE its transaction (backend pid {pid_b}, transaction id {txid_b & XID_MASK}), rows written, NOT committed")

        # --- C: a valid flight that needs the same aircraft and airports
        cC = connect()
        pid_c = cC.info.backend_pid
        out_c: dict = {}
        txid_c: list[int] = []

        def run_c():
            out_c["r"] = schedule_flight(cC, a_for_bc, o, d, base + timedelta(hours=6), base + timedelta(hours=9), lock=lock,
                                         on_step=lambda s: txid_c.append(cC.execute("SELECT txid_current()").fetchone()[0]) if s == "arrival_slot_inserted" else None)
            tl.add("C", f"finished: {out_c['r'].status}")

        tl.add("C", f"BEGIN schedule_flight(aircraft {a_for_bc}, a different, non-overlapping time, lock={lock})")
        tc = threading.Thread(target=run_c)
        tc.start()
        _wait_until(lambda: _waiting_on_lock(ctl, pid_c) or not tc.is_alive(), 3.0)
        c_blocked = _waiting_on_lock(ctl, pid_c)
        tl.add("C", "is BLOCKED by a lock B holds" if c_blocked else "was NOT blocked (B holds no explicit lock), it ran straight through")

        # --- the world while B is alive
        alive = ["While B is alive (before the kill)"]
        st = _backend_state(ctl, pid_b)
        alive.append(f"  B backend {pid_b}: state = {st[0] if st else 'gone'}")
        held = _held_locks(ctl, pid_b)
        alive.append("  Locks B holds:")
        alive += format_table(["type", "on", "mode", "granted"], held, indent="    ")
        if c_blocked:
            alive.append(f"  C backend {pid_c}: WAITING ({_backend_state(ctl, pid_c)[1]}), blocked by B (pid {pid_b})")
        visible_b = ctl.execute("SELECT COUNT(*) FROM flight WHERE flight_id = %s", (info["flight_id"],)).fetchone()[0]
        alive.append(f"  Can another session see B's flight {info['flight_id']}? {'YES' if visible_b else 'no: it is uncommitted'}")
        if caps.pageinspect:
            alive.append("  B's row versions already sit on the table pages (xmin = B's transaction id, no commit hint):")
            alive.append("    " + (_tuple_header(ctl, "flight", info["flight_ctid"]) or "flight row not found"))
            for _, op, ctid in info["slots"]:
                alive.append("    " + (_tuple_header(ctl, "airport_slot", ctid) or "slot row not found"))
        lsn_b_ready = ctl.execute("SELECT pg_current_wal_insert_lsn()::text").fetchone()[0]

        # --- the crash
        tl.add("B", "KILLED with SIGKILL: no ROLLBACK, no goodbye message; the process simply vanishes")
        killed_at = tl.now()
        proc.kill()
        proc.wait(timeout=10)
        gone = _wait_until(lambda: _backend_state(ctl, pid_b) is None, 10.0)
        tl.add("SERVER", f"noticed the dead connection after {tl.now() - killed_at:.0f} ms: B's backend is gone, rolled back, locks released" if gone
               else "did NOT notice the dead connection within 10 s")
        # the status flips to 'aborted' only after the ABORT record has been written, so wait for it before reading the log
        _wait_until(lambda: _status(ctl, txid_b) == "aborted", 10.0)
        tc.join(20)

        # --- the world after
        after = ["After the kill"]
        after.append(f"  B backend {pid_b}: {'gone' if gone else 'STILL PRESENT'}")
        leftover = _held_locks(ctl, pid_b)
        after.append(f"  Locks still held by B: {len(leftover)}")
        status_b = _status(ctl, txid_b)
        after.append(f"  B's transaction status: {status_b}")
        visible_after = ctl.execute("SELECT COUNT(*) FROM flight WHERE flight_id = %s", (info["flight_id"],)).fetchone()[0]
        after.append(f"  Can anyone see B's flight now? {'YES' if visible_after else 'no: it never became visible'}")
        if caps.pageinspect:
            after.append("  B's row versions stay on the pages as dead tuples until the server's cleanup (pruning/VACUUM) reclaims them:")
            after.append("    " + (_tuple_header(ctl, "flight", info["flight_ctid"]) or "flight row not found"))
        if "r" in out_c:
            after.append(f"  C finished: {out_c['r'].status}" + ("" if out_c["r"].ok else f" ({out_c['r'].reason})") +
                         ("  (it waited for B's locks and then went ahead)" if c_blocked else ""))
        status_a, status_c = _status(ctl, txid_a[0]) if txid_a else "unknown", _status(ctl, txid_c[0]) if txid_c else "unknown"

        # --- the log
        _flush_wal(ctl)   # an ABORT record is not force-flushed the way a COMMIT is
        lsn_end = ctl.execute("SELECT pg_current_wal_flush_lsn()::text").fetchone()[0]
        positions = [("start", lsn_start, 0)]
        for label, lsn in (("after A commits", lsn_after_a), ("B in flight", lsn_b_ready), ("end (flushed)", lsn_end)):
            positions.append((label, lsn, ctl.execute("SELECT pg_wal_lsn_diff(%s::pg_lsn, %s::pg_lsn)::bigint", (lsn, positions[-1][1])).fetchone()[0]))
        labels = {txid_a[0] & XID_MASK: "A"} if txid_a else {}
        labels[txid_b & XID_MASK] = "B"
        if txid_c:
            labels[txid_c[0] & XID_MASK] = "C"
        rows, source, log_notes = (None, "not requested", []) if log_tier == "none" else read_log(ctl, caps, log_tier, lsn_start, lsn_end, list(labels))
        log = ["The write-ahead log"]
        log.append("  Log position as the demo ran (WAL is the durable record every change is written to first):")
        log += format_table(["moment", "LSN", "WAL bytes since previous"], positions, indent="    ")
        checks: list[Check] = []
        ends: dict[str, str] = {}
        if rows is not None:
            log.append(f"  Records for the three transactions, read with {source}:")
            log += format_table(["LSN", "tx", "who", "component", "record", "bytes", "detail"],
                                [(r[0], r[1], labels.get(r[1], "?"), r[2], r[3], r[4], (r[5] or "")[:46]) for r in rows], indent="    ")
            for who in "ABC":
                mine = [r for r in rows if labels.get(r[1]) == who]
                final = next((r[3] for r in reversed(mine) if r[2] == "Transaction"), "none")
                ends[who] = final
            log.append("  How each transaction ends in the log: " + "   ".join(f"{w}: {ends[w]}" for w in "ABC"))
            checks += [Check("log: A ends with a COMMIT record", ends["A"] == "COMMIT"),
                       Check("log: B ends with an ABORT record and has no COMMIT record (the server cleaned up after it)",
                             ends["B"] == "ABORT" and not any(labels.get(r[1]) == "B" and r[3] == "COMMIT" for r in rows)),
                       Check("log: C ends with a COMMIT record", ends["C"] == "COMMIT")]
        else:
            log.append(f"  Individual log records are not available here, so only positions and statuses are shown.")
            log += [f"  {n}" for n in caps.notes + log_notes]
            log.append(f"  Transaction status as PostgreSQL records it: A = {status_a}, B = {status_b}, C = {status_c}")
        log.append("")
        log.append("  Reading it: committed work is protected by its COMMIT record. B's changes were logged, but without a")
        log.append("  COMMIT they never count; PostgreSQL has no undo log, it just never shows rows whose transaction did not commit.")
        log.append("  Here the server survived, so it wrote an ABORT for B. If the whole server had crashed instead there would be")
        log.append("  no ABORT either: recovery would replay A's and C's changes from this log and treat B as aborted for lack of a COMMIT.")

        checks = [Check("B's flight is invisible to other sessions while B is alive", visible_b == 0),
                  Check("B held locks while it was alive", len(held) > 0, f"{len(held)} lock entries"),
                  (Check("C was blocked by B's locks while B was alive", c_blocked) if lock != "none"
                   else Check("with lock=none, C was not made to wait", not c_blocked)),
                  Check("after the kill the server rolled B back: backend gone, no locks left", gone and not leftover),
                  Check("B's transaction is recorded as aborted", status_b == "aborted", status_b),
                  Check("B's rows never became visible", visible_after == 0),
                  Check("C went ahead and committed once B's locks were released", "r" in out_c and out_c["r"].ok),
                  Check("A committed", res_a.ok and status_a == "committed", status_a)] + checks
        report_lines = (["", "=" * 78, f"CRASH DEMO: a client dies mid-transaction (B: lock={lock}, killed after '{crash_at}')", "=" * 78, "",
                         "Setup", f"  Three valid flights {ocode} -> {dcode}. A (aircraft {a_for_a}) commits normally. B and C use aircraft {a_for_bc}",
                         "  at different, non-overlapping times. B runs in its own process and is killed mid-transaction.",
                         f"  Server: PostgreSQL {caps.version}. Log reading: {source}.", "", "Timeline"] + tl.lines() + [""] + alive + [""] + after + [""] + log)
        extra = {"log_source": source, "caps": caps, "ends": ends, "c_blocked": c_blocked}
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
        for c in (cA, cC):
            if c is not None:
                c.close()
        if aircraft and base is not None:
            _delete_flights(ctl, aircraft, base)
    checks.append(Check("database restored to its state before the run", row_counts(ctl) == before_counts))
    ctl.close()
    return CrashReport(report_lines, checks, extra)


def format_crash_demo(rep: CrashReport) -> list[str]:
    lines = list(rep.lines) + ["", "Verification"]
    lines += [f"  [{'PASS' if c.passed else 'FAIL'}] {c.name}" + (f"  ({c.detail})" if c.detail else "") for c in rep.checks]
    lines += ["", "RESULT: " + ("as expected." if rep.passed else "UNEXPECTED OUTCOME. See the FAIL lines above.")]
    return lines


# ------------------------------------------------------------------ CLI

def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check", help="show what this PostgreSQL lets us inspect")
    r = sub.add_parser("run", help="run the crash demo")
    r.add_argument("--lock", choices=LOCK_MODES, default="both", help="locks B and C take (default: both)")
    r.add_argument("--crash-at", choices=CRASH_STEPS, default="departure_slot_inserted", help="where B is killed")
    r.add_argument("--log", choices=["auto", "walinspect", "waldump", "none"], default="auto", help="how to read the log")
    r.add_argument("--seed", type=int, default=157)
    c = sub.add_parser("_child")
    c.add_argument("payload")
    args = ap.parse_args(argv)
    if args.cmd == "_child":
        _child_main(args.payload)
        return 0
    if args.cmd == "check":
        ctl = connect(autocommit=True)
        print("\n".join(describe(probe(ctl))))
        return 0
    try:
        print("\n".join(format_crash_demo(run_crash_demo(args.lock, args.crash_at, args.seed, args.log))))
    except (ExperimentError, ValueError, RuntimeError) as e:
        print(f"error: {e}")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
