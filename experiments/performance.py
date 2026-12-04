"""Phase 5: performance evaluation. How do isolation level and lock mode change throughput and latency as load grows?

A race (see concurrency.py) always has exactly one winner, so it cannot measure throughput. This runs a SUSTAINED
workload instead: a fixed TOTAL number of transactions is split evenly across W workers, each on its own connection, so
every point on a chart does the same job and only the parallelism changes. A fraction of the requests
(--contention) aim at a few shared "hot" records and so genuinely conflict; the rest touch records nobody else wants.
Because every request is generated up front, the expected number of commits is known exactly:

    expected commits = (requests that touch private records) + (distinct hot records requested, one winner each)

A run is correct when nothing violates the integrity view; any commits missing from `expected` are work lost to aborts
that exhausted their retries (a performance cost, not corruption).

    python -m experiments.performance --scenario seat --workers 1,2,4,8,16 --isolation all
    python -m experiments.performance --scenario schedule --workers 1,4,16 --isolation rc --lock none,slots

Each run prints a table and saves a chart plus the raw numbers (CSV and JSON) in docs/performance/.
Throughput = committed transactions per second of wall-clock time. Latency = time from a request's first attempt to its
final outcome, including retries and rejections. Numbers are from THIS machine (client and database share it), so read
the shapes and ratios, not the absolute values.
"""
import argparse
import csv
import json
import math
import os
import platform
import random
import statistics
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable

from afms.book_seat import LOCK_MODES as SEAT_LOCKS, book_seat
from afms.db import ISOLATION_LEVELS, connect
from afms.integrity import check, row_counts
from afms.schedule_flight import LOCK_MODES as FLIGHT_LOCKS, schedule_flight
from afms.tx import ABORTED, COMMITTED, REJECTED
from experiments.concurrency import ExperimentError, _airport_pair, _free_window_start, _ids
from experiments.harness import format_table

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUT = ROOT / "docs" / "performance"
ISO_SHORT = {"READ COMMITTED": "rc", "REPEATABLE READ": "rr", "SERIALIZABLE": "ser"}
ISO_ALIASES = {"rc": "READ COMMITTED", "read-committed": "READ COMMITTED", "rr": "REPEATABLE READ",
               "repeatable-read": "REPEATABLE READ", "ser": "SERIALIZABLE", "serializable": "SERIALIZABLE"}


# ------------------------------------------------------------------ workloads

@dataclass
class Workload:
    requests: list[list[tuple]]            # one list of requests per worker
    call: Callable                         # (conn, request, lock) -> TxResult
    expected: int                          # commits a perfect system would make
    hot_requests: int
    hot_targets_hit: int
    cleanup: Callable


def _kinds(rng, workers, per_worker, contention):
    return [[rng.random() < contention for _ in range(per_worker)] for _ in range(workers)]


def _build_seat(ctl, workers, per_worker, contention, hot_n, rng) -> Workload:
    """Every request is a valid booking by a distinct passenger. Cold ones take a seat nobody else wants; hot ones
    pick one of hot_n shared seats, so for each hot seat exactly one request can win."""
    kinds = _kinds(rng, workers, per_worker, contention)
    total = workers * per_worker
    cold_n = sum(not k for row in kinds for k in row)
    need = cold_n + hot_n
    flights = _ids(ctl, "SELECT flight_id FROM flight ORDER BY flight_id")
    rng.shuffle(flights)
    pool, free = [], []
    for start in range(0, len(flights), 40):
        pool += flights[start:start + 40]
        free = ctl.execute("SELECT flight_id, seat_id FROM v_flight_open_seats WHERE flight_id = ANY(%s) ORDER BY flight_id, seat_id",
                           (pool,)).fetchall()
        if len(free) >= need:
            break
    if len(free) < need:
        raise ExperimentError(f"only {len(free)} free seats exist but this workload needs {need}; reduce workers or per-worker")
    holders = set(_ids(ctl, "SELECT DISTINCT passenger_id FROM reservation WHERE flight_id = ANY(%s)", (pool,)))
    candidates = [p for p in _ids(ctl, "SELECT passenger_id FROM passenger ORDER BY passenger_id") if p not in holders]
    if len(candidates) < total:
        raise ExperimentError(f"only {len(candidates)} passengers are free but this workload needs {total}; reduce workers or per-worker")
    free = [tuple(r) for r in free]
    rng.shuffle(free)
    hot_targets, cold_seats = free[:hot_n], free[hot_n:hot_n + cold_n]
    passengers = rng.sample(candidates, total)
    requests: list[list[tuple]] = [[] for _ in range(workers)]
    used_hot, ci, pi = set(), 0, 0
    for w in range(workers):
        for hot in kinds[w]:
            if hot:
                flight, seat = rng.choice(hot_targets)
                used_hot.add((flight, seat))
            else:
                flight, seat = cold_seats[ci]
                ci += 1
            requests[w].append((passengers[pi], flight, seat))
            pi += 1
    max_id = ctl.execute("SELECT COALESCE(MAX(reservation_id), 0) FROM reservation").fetchone()[0]
    return Workload(requests, lambda conn, r, lock: book_seat(conn, r[0], r[1], r[2], lock=lock), cold_n + len(used_hot),
                    total - cold_n, len(used_hot), lambda c: c.execute("DELETE FROM reservation WHERE reservation_id > %s", (max_id,)))


def _build_schedule(ctl, workers, per_worker, contention, hot_n, rng) -> Workload:
    """Every request is a valid flight on the worker's own aircraft. Cold ones use times nobody else uses; hot ones all
    arrive at the shared destination at one of hot_n shared times, so for each hot arrival slot exactly one can win."""
    pool = _ids(ctl, "SELECT aircraft_id FROM aircraft ORDER BY aircraft_id")
    if workers > len(pool):
        raise ExperimentError(f"only {len(pool)} aircraft exist; at most {len(pool)} workers for scheduling")
    aircraft = rng.sample(pool, workers)
    (origin, _), (dest, _) = _airport_pair(ctl, rng)
    base = _free_window_start(ctl)
    hot_base = base + timedelta(days=per_worker + 2)          # a region of time no cold request uses
    kinds = _kinds(rng, workers, per_worker, contention)
    requests: list[list[tuple]] = [[] for _ in range(workers)]
    used_hot, cold_n = set(), 0
    for w in range(workers):
        for k, hot in enumerate(kinds[w]):
            if hot:
                h = rng.randrange(hot_n)
                used_hot.add(h)
                arr = hot_base + timedelta(days=h)            # shared arrival slot
                dep = arr - timedelta(hours=2, minutes=15 * w)  # own departure slot (distinct per worker)
            else:
                cold_n += 1
                dep = base + timedelta(days=k, minutes=15 * w)  # unique per (worker, request): a day apart on one aircraft
                arr = dep + timedelta(hours=2)
            requests[w].append((aircraft[w], origin, dest, dep, arr))
    max_id = ctl.execute("SELECT COALESCE(MAX(flight_id), 0) FROM flight").fetchone()[0]

    def cleanup(c):
        c.execute("DELETE FROM airport_slot WHERE flight_id > %s", (max_id,))
        c.execute("DELETE FROM flight WHERE flight_id > %s", (max_id,))

    return Workload(requests, lambda conn, r, lock: schedule_flight(conn, r[0], r[1], r[2], r[3], r[4], lock=lock),
                    cold_n + len(used_hot), workers * per_worker - cold_n, len(used_hot), cleanup)


@dataclass(frozen=True)
class Scenario:
    key: str
    title: str
    hot_noun: str
    locks: tuple
    build: Callable


SCENARIOS = {
    "seat": Scenario("seat", "Seat reservation", "seats", SEAT_LOCKS, _build_seat),
    "schedule": Scenario("schedule", "Flight scheduling", "arrival slots", FLIGHT_LOCKS, _build_schedule),
}


# ------------------------------------------------------------------ running

@dataclass
class RunResult:
    scenario: str
    isolation: str
    lock: str
    workers: int
    n_tx: int
    wall_s: float
    committed: int
    rejected: int
    aborted: int
    retries: int
    expected: int
    latencies_ms: list[float] = field(repr=False)
    violations: dict = field(default_factory=dict)
    restored: bool = True

    @property
    def throughput(self) -> float:
        return self.committed / self.wall_s

    @property
    def mean_ms(self) -> float:
        return sum(self.latencies_ms) / len(self.latencies_ms)

    @property
    def p95_ms(self) -> float:
        lat = sorted(self.latencies_ms)
        return lat[max(0, math.ceil(0.95 * len(lat)) - 1)]


def run_config(scenario: str, workers: int, per_worker: int, contention: float, hot_n: int, isolation: str,
               lock: str = "none", retries: int = 3, seed: int = 157) -> RunResult:
    spec = SCENARIOS[scenario]
    if lock not in spec.locks:
        raise ValueError(f"lock must be one of {spec.locks} for scenario '{scenario}'")
    if isolation not in ISOLATION_LEVELS:
        raise ValueError(f"isolation must be one of {list(ISOLATION_LEVELS)}")
    if not 1 <= workers <= 40:
        raise ValueError("workers must be between 1 and 40")
    if not 1 <= per_worker <= 1000:
        raise ValueError("per_worker must be between 1 and 1000")
    if not 0.0 <= contention <= 1.0:
        raise ValueError("contention must be between 0 and 1")
    if not 1 <= hot_n <= 50:
        raise ValueError("hot targets must be between 1 and 50")
    if not 0 <= retries <= 10:
        raise ValueError("retries must be between 0 and 10")
    ctl = connect(autocommit=True)
    wl = None
    try:
        before_counts, before_viol = row_counts(ctl), check(ctl)
        wl = spec.build(ctl, workers, per_worker, contention, hot_n, random.Random(seed))
        outcomes: list[list[tuple]] = [[] for _ in range(workers)]
        errors: list = []
        barrier = threading.Barrier(workers + 1)

        def worker(w: int) -> None:
            try:
                conn = connect(isolation=isolation)
            except BaseException as e:
                errors.append(e)
                barrier.abort()
                return
            try:
                barrier.wait(timeout=60)
                for req in wl.requests[w]:
                    started, attempts = time.perf_counter(), 0
                    while True:
                        attempts += 1
                        res = wl.call(conn, req, lock)
                        if res.status != ABORTED or attempts > retries:
                            break
                    outcomes[w].append((res.status, (time.perf_counter() - started) * 1000, attempts))
            except BaseException as e:
                errors.append(e)
            finally:
                conn.close()

        threads = [threading.Thread(target=worker, args=(w,)) for w in range(workers)]
        for t in threads:
            t.start()
        barrier.wait(timeout=60)
        t_start = time.perf_counter()
        for t in threads:
            t.join(timeout=900)
        wall = time.perf_counter() - t_start
        if errors:
            raise RuntimeError(f"worker failed: {errors[0]!r}")
        flat = [o for row in outcomes for o in row]
        after = check(ctl)
        violations = {k: v - before_viol.get(k, 0) for k, v in after.items() if v > before_viol.get(k, 0)}
    finally:
        if wl:
            wl.cleanup(ctl)
    restored = row_counts(ctl) == before_counts
    ctl.close()
    return RunResult(scenario, isolation, lock, workers, len(flat), wall, sum(o[0] == COMMITTED for o in flat),
                     sum(o[0] == REJECTED for o in flat), sum(o[0] == ABORTED for o in flat), sum(o[2] - 1 for o in flat),
                     wl.expected, [o[1] for o in flat], violations, restored)


# ------------------------------------------------------------------ sweeping and summarizing

def summarize(runs: list[RunResult]) -> dict:
    """One row per (isolation, lock, workers), taking the median across repetitions."""
    med = statistics.median
    first = runs[0]
    tput = [r.throughput for r in runs]
    return {
        "scenario": first.scenario, "isolation": first.isolation, "lock": first.lock, "workers": first.workers, "reps": len(runs),
        "tx_per_run": first.n_tx, "throughput": med(tput), "throughput_min": min(tput), "throughput_max": max(tput),
        "mean_ms": med(r.mean_ms for r in runs), "p95_ms": med(r.p95_ms for r in runs),
        "committed": med(r.committed for r in runs), "rejected": med(r.rejected for r in runs), "aborted": med(r.aborted for r in runs),
        "retries": med(r.retries for r in runs), "expected": med(r.expected for r in runs),
        "shortfall": med(r.expected - r.committed for r in runs),
        "violations": sum(sum(r.violations.values()) for r in runs), "all_restored": all(r.restored for r in runs),
    }


def format_summary(rows: list[dict]) -> list[str]:
    table = [(r["isolation"], r["lock"], r["workers"], r["tx_per_run"], f"{r['throughput']:.0f}", f"{r['mean_ms']:.1f}",
              f"{r['p95_ms']:.1f}", f"{r['committed']:.0f}", f"{r['shortfall']:.0f}", f"{r['rejected']:.0f}",
              f"{r['retries']:.0f}", r["violations"]) for r in rows]
    return format_table(["isolation", "lock", "workers", "tx", "commits/s", "mean ms", "p95 ms", "committed",
                         "lost to aborts", "rejected", "retries", "violations"], table)


def run_sweep(scenario: str, workers_list: list[int], isolations: list[str], locks: list[str], total: int = 800,
              contention: float = 0.3, hot_n: int = 4, reps: int = 3, retries: int = 3, seed: int = 157,
              progress: Callable[[str], None] = lambda s: None) -> list[dict]:
    combos = [(i, l) for i in isolations for l in locks]
    n_runs = len(combos) * len(workers_list) * reps
    buckets: dict[tuple, list[RunResult]] = {}
    done = 0
    for rep in range(reps):                      # repetitions outermost so drift in machine load spreads over every line
        for workers in workers_list:
            for isolation, lock in combos:
                done += 1
                progress(f"  [{done}/{n_runs}] {isolation}, lock={lock}, {workers} worker(s), repetition {rep + 1}/{reps}")
                buckets.setdefault((isolation, lock, workers), []).append(
                    run_config(scenario, workers, max(1, total // workers), contention, hot_n, isolation, lock, retries, seed + rep))
    return [summarize(buckets[(i, l, w)]) for i, l in combos for w in workers_list]


# ------------------------------------------------------------------ chart and saved results

COLORS = {"READ COMMITTED": "#1f77b4", "REPEATABLE READ": "#ff7f0e", "SERIALIZABLE": "#2ca02c"}
LOCK_STYLES = ["-", "--", "-.", ":"]
MARKERS = ["o", "s", "^", "D"]


def _series(rows):
    keys = []
    for r in rows:
        if (r["isolation"], r["lock"]) not in keys:
            keys.append((r["isolation"], r["lock"]))
    return keys


def build_figure(rows: list[dict], config: dict):
    """Draw the two-panel chart and return the figure. Uses the font bundled with matplotlib so the layout is the same on
    every machine (a wider system font once clipped the subtitle)."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    with plt.rc_context({"font.family": "DejaVu Sans"}):
        return _draw_figure(plt, rows, config)


def _draw_figure(plt, rows: list[dict], config: dict):
    from matplotlib.lines import Line2D

    keys = _series(rows)
    isolations = list(dict.fromkeys(k[0] for k in keys))
    locks = list(dict.fromkeys(k[1] for k in keys))
    many_iso, many_lock = len(isolations) > 1, len(locks) > 1
    lock_palette = ["#1f77b4", "#d62728", "#2ca02c", "#9467bd"]
    fig, (ax_t, ax_l) = plt.subplots(1, 2, figsize=(14, 5.9))
    for iso, lock in keys:
        pts = sorted((r for r in rows if r["isolation"] == iso and r["lock"] == lock), key=lambda r: r["workers"])
        x = [r["workers"] for r in pts]
        color = COLORS[iso] if (many_iso or not many_lock) else lock_palette[locks.index(lock) % 4]
        ls = LOCK_STYLES[locks.index(lock) % 4] if (many_iso and many_lock) else "-"
        mk = MARKERS[locks.index(lock) % 4] if many_lock else "o"
        label = " / ".join(p for p in ([iso] if many_iso or not many_lock else []) + ([f"lock={lock}"] if many_lock else []))
        label = label or iso
        ax_t.plot(x, [r["throughput"] for r in pts], ls, color=color, marker=mk, lw=2.4, ms=7, label=label)
        ax_t.fill_between(x, [r["throughput_min"] for r in pts], [r["throughput_max"] for r in pts], color=color, alpha=0.13)
        ax_l.plot(x, [r["p95_ms"] for r in pts], ls, color=color, marker=mk, lw=2.4, ms=7)
        ax_l.plot(x, [r["mean_ms"] for r in pts], ":", color=color, lw=1.6, alpha=0.9)
    xs = sorted({r["workers"] for r in rows})
    for ax in (ax_t, ax_l):
        ax.set_xscale("log", base=2)
        ax.set_xticks(xs)
        ax.set_xticklabels([str(v) for v in xs])
        ax.minorticks_off()
        ax.set_xlabel("Concurrent workers (one database connection each)", fontsize=11)
        ax.grid(True, alpha=0.3)
    ax_t.set_ylabel("Throughput: committed transactions per second", fontsize=11)
    ax_t.set_ylim(bottom=0)
    ax_t.set_title("Throughput (higher is better)", fontsize=13, fontweight="bold")
    ax_l.set_yscale("log")
    from matplotlib.ticker import FuncFormatter
    plain = FuncFormatter(lambda v, _: f"{v:g}")
    ax_l.yaxis.set_major_formatter(plain)
    ax_l.yaxis.set_minor_formatter(plain)
    ax_l.tick_params(axis="y", which="minor", labelsize=8)
    ax_l.set_ylabel("Latency per transaction, milliseconds (log scale)", fontsize=11)
    ax_l.set_title("Latency (lower is better)", fontsize=13, fontweight="bold")
    ax_l.legend(handles=[Line2D([0], [0], color="#555", lw=2.4, label="p95 (slowest 5%)"),
                         Line2D([0], [0], color="#555", lw=1.6, ls=":", label="mean")], loc="upper left", fontsize=10, frameon=True)
    ax_t.legend(loc="best", fontsize=10, frameon=True)
    noun = SCENARIOS[config["scenario"]].hot_noun
    fig.suptitle(f"{SCENARIOS[config['scenario']].title}: how throughput and latency change as load grows", fontsize=16, fontweight="bold", y=0.985)
    fig.text(0.5, 0.925,
             f"{config['total_tx']} transactions per run, split across the workers  |  retries on abort: {config['retries']}  |  "
             f"median of {config['reps']} runs (band = min to max)\n"
             f"{config['contention']:.0%} of requests compete for {config['hot_targets']} shared {noun}; the rest touch private records",
             ha="center", va="top", fontsize=10.5, color="#333", linespacing=1.5)
    viol = sum(r["violations"] for r in rows)
    fig.text(0.5, 0.012,
             f"Integrity violations across all runs: {viol}   |   PostgreSQL {config['server']}   |   {config['cpus']} CPU core{'s' if config['cpus'] != 1 else ''}   |   "
             f"seed {config['seed']}   |   {config['timestamp']}\n"
             f"Client and database share one machine: compare shapes between lines, not absolute numbers",
             ha="center", va="bottom", fontsize=8.5, color="#555", linespacing=1.5)
    fig.tight_layout(rect=(0, 0.07, 1, 0.855))
    return fig


def make_chart(rows: list[dict], config: dict, path: Path) -> Path:
    import matplotlib.pyplot as plt
    fig = build_figure(rows, config)
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def _stem(config: dict, rows: list[dict]) -> str:
    isos = "-".join(ISO_SHORT[i] for i in dict.fromkeys(r["isolation"] for r in rows))
    locks = "-".join(dict.fromkeys(r["lock"] for r in rows))
    ws = sorted({r["workers"] for r in rows})
    stamp = config["timestamp"].replace("-", "").replace(":", "").replace(" ", "-")
    return f"{config['scenario']}_w{ws[0]}-{ws[-1]}_{isos}_lock-{locks}_c{round(config['contention'] * 100)}_{stamp}"


def save_results(rows: list[dict], config: dict, out_dir: Path, chart: bool = True) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    stem = _stem(config, rows)
    csv_path, json_path = out_dir / f"{stem}.csv", out_dir / f"{stem}.json"
    with csv_path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    json_path.write_text(json.dumps({"config": config, "results": rows}, indent=2))
    paths = {"csv": csv_path, "json": json_path}
    if chart:
        paths["chart"] = make_chart(rows, config, out_dir / f"{stem}.png")
    return paths


def _environment() -> dict:
    with connect(autocommit=True) as c:
        server = c.execute("SHOW server_version").fetchone()[0].split(" ")[0]
    return {"server": server, "cpus": os.cpu_count(), "python": platform.python_version()}


def console() -> Callable[[str], None]:
    """print(), except progress lines overwrite each other on one line."""
    state = {"progress": False}

    def emit(line: str) -> None:
        if line.startswith("  ["):
            print(f"\r{line:<96}", end="", flush=True)
            state["progress"] = True
        else:
            if state["progress"]:
                print()
                state["progress"] = False
            print(line)
    return emit


def run_performance(scenario: str, workers_list: list[int], isolations: list[str], locks: list[str], total: int = 800,
                    contention: float = 0.3, hot_n: int = 4, reps: int = 3, retries: int = 3, seed: int = 157,
                    out_dir: Path | None = None, chart: bool = True, out: Callable[[str], None] | None = None):
    out = out or console()
    out_dir = out_dir or DEFAULT_OUT
    config = {"scenario": scenario, "workers": workers_list, "isolations": isolations, "locks": locks, "total_tx": total,
              "contention": contention, "hot_targets": hot_n, "reps": reps, "retries": retries, "seed": seed,
              "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), **_environment()}
    out(f"\nPerformance run: {SCENARIOS[scenario].title}, workers {workers_list}, {len(isolations)} isolation level(s), "
        f"{len(locks)} lock mode(s), {reps} repetition(s) each")
    started = time.perf_counter()
    rows = run_sweep(scenario, workers_list, isolations, locks, total, contention, hot_n, reps, retries, seed, progress=out)
    config["elapsed_s"] = round(time.perf_counter() - started, 1)
    out("")
    for line in format_summary(rows):
        out(line)
    out("")
    out("  commits/s = committed transactions per second of wall-clock time. Latency counts each request from its first attempt to its final")
    out("  outcome (retries and rejections included). 'lost to aborts' = commits a perfect system would have made (private requests + one winner")
    out("  per hot record) minus commits actually made: requests PostgreSQL aborted until they ran out of retries. 'rejected' = legitimate losers.")
    out("  All figures are medians over the repetitions.")
    paths = save_results(rows, config, out_dir, chart)
    out("")
    for kind, p in paths.items():
        try:
            shown = p.relative_to(ROOT)
        except ValueError:
            shown = p
        out(f"  saved {kind:<5}: {shown}")
    return rows, paths


# ------------------------------------------------------------------ CLI

def _parse_ints(text: str) -> list[int]:
    try:
        values = [int(t) for t in text.split(",") if t.strip()]
    except ValueError:
        raise ValueError(f"expected a comma-separated list of whole numbers, got '{text}'")
    if not values or any(v < 1 or v > 40 for v in values):
        raise ValueError("worker counts must be between 1 and 40")
    return sorted(set(values))


def _parse_isolations(text: str) -> list[str]:
    if text == "all":
        return list(ISOLATION_LEVELS)
    out = []
    for t in text.split(","):
        if t.strip() not in ISO_ALIASES:
            raise ValueError(f"unknown isolation level '{t}' (use rc, rr, ser, a full name, or all)")
        out.append(ISO_ALIASES[t.strip()])
    return list(dict.fromkeys(out))


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scenario", choices=list(SCENARIOS), required=True)
    ap.add_argument("--workers", default="1,2,4,8,16", help="comma-separated worker counts to sweep (1-40)")
    ap.add_argument("--isolation", default="all", help="all, or a comma list of rc, rr, ser")
    ap.add_argument("--lock", default="none", help="comma list of lock modes, or all (seat: none,seat,flight; schedule: none,aircraft,slots,both)")
    ap.add_argument("--total", type=int, default=800, help="total transactions per run, split evenly across the workers")
    ap.add_argument("--contention", type=float, default=0.3, help="fraction of requests aimed at shared hot records (0-1)")
    ap.add_argument("--hot", type=int, default=4, help="number of shared hot records")
    ap.add_argument("--reps", type=int, default=3, help="repetitions per point; the median is reported")
    ap.add_argument("--retries", type=int, default=3, help="re-run a transaction PostgreSQL aborted, up to this many times")
    ap.add_argument("--seed", type=int, default=157)
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT, help="directory for the chart and raw results")
    ap.add_argument("--no-chart", action="store_true")
    args = ap.parse_args(argv)
    try:
        locks = list(SCENARIOS[args.scenario].locks) if args.lock == "all" else [t.strip() for t in args.lock.split(",")]
        bad = [l for l in locks if l not in SCENARIOS[args.scenario].locks]
        if bad:
            raise ValueError(f"unknown lock mode(s) {bad} for scenario '{args.scenario}'")
        workers = _parse_ints(args.workers)
        if not 20 <= args.total <= 20000 or args.total < max(workers):
            raise ValueError("--total must be between 20 and 20000 and at least the largest worker count")
        run_performance(args.scenario, workers, _parse_isolations(args.isolation), locks, args.total,
                        args.contention, args.hot, args.reps, args.retries, args.seed, args.out, not args.no_chart)
    except (ExperimentError, ValueError) as e:
        print(f"error: {e}")
        return 2
    except ImportError:
        print("error: charting needs matplotlib (pip install -r requirements.txt); re-run with --no-chart to skip the chart")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
