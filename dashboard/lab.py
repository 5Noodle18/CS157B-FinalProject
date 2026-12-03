"""Dashboard front end for the concurrency experiments (same code the CLI runs)."""
from afms.db import ISOLATION_LEVELS
from afms.book_seat import LOCK_MODES as SEAT_LOCKS
from experiments.concurrency import SCENARIOS, ExperimentError, run_experiment
from afms.schedule_flight import LOCK_MODES as FLIGHT_LOCKS
from experiments.locking import format_demo, run_blocking_demo, run_deadlock_demo
from experiments.performance import DEFAULT_OUT, SCENARIOS as PERF_SCENARIOS, run_performance
from experiments.recovery import CRASH_STEPS, format_crash_demo, run_crash_demo

from dashboard.session import Session
from dashboard.ui import ask, ask_int, choose

SCENARIO_TEXT = {
    "seat": "Same seat: x passengers all try to book the same seat on the same flight",
    "slot": "Same arrival slot: x flights all try to land in the same 15-minute slot",
    "aircraft": "Same aircraft: x flights try to use one aircraft at overlapping times (no database constraint guards this)",
}


def concurrency_experiment(s: Session) -> None:
    print("\nConcurrency experiment: x VALID transactions race for the same record, each on its own connection.")
    print("Real rows from the seeded database are used and removed afterwards, so you can run it again and again.")
    keys = list(SCENARIOS)
    scenario = keys[choose("Which race?", [SCENARIO_TEXT[k] for k in keys]) - 1]
    workers = ask_int("\nHow many simultaneous transactions (connections)?", 8, 2, 40)

    levels = list(ISOLATION_LEVELS)
    pick = choose("Isolation level for every worker:", levels + ["compare all three"], levels.index(s.isolation) + 1)
    isolations = levels if pick == len(levels) + 1 else [levels[pick - 1]]

    modes = list(SCENARIOS[scenario].locks)
    current = s.seat_lock if scenario == "seat" else s.aircraft_lock
    pick = choose("Explicit lock mode (SELECT ... FOR UPDATE):", modes + ["compare all modes"], modes.index(current) + 1)
    locks = modes if pick == len(modes) + 1 else [modes[pick - 1]]

    trials = ask_int("\nTrials per combination (more than 1 prints a comparison table instead of per-worker detail)", 1, 1, 200)
    retries = ask_int("\nAutomatic retries when PostgreSQL aborts a transaction (0 = none)", 0, 0, 10)
    runs = len(isolations) * len(locks) * trials
    print(f"\nReady: {workers} workers x {len(isolations)} isolation level(s) x {len(locks)} lock mode(s) x {trials} trial(s) = {runs} run(s).")
    ask("Press Enter to start, or q to cancel: ")
    try:
        run_experiment(scenario, workers, isolations, locks, trials, retries=retries)
    except ExperimentError as e:
        print(f"\n  Cannot run this experiment on the current data: {e}")


def locking_demo(s: Session) -> None:
    print("\nLocking demos: two transactions are paused at an exact step so you can watch what PostgreSQL does.")
    which = choose("Which demo?", ["Lock wait: one booking blocks another (watch pg_locks)",
                                   "Deadlock: lock the same two airport resources in opposite orders, then fix it"])
    levels = list(ISOLATION_LEVELS)
    isolation = levels[choose("Isolation level:", levels, levels.index(s.isolation) + 1) - 1]
    try:
        if which == 1:
            lock = SEAT_LOCKS[choose("Lock mode for book_seat (try 'none' too, to see the difference):", list(SEAT_LOCKS), 2) - 1]
            ask("\nPress Enter to run, or q to cancel: ")
            reports = [run_blocking_demo(lock, isolation)]
        else:
            pick = choose("Lock order for the second transaction:",
                          ["reversed (this deadlocks)", "canonical (same order as the first: no deadlock)", "run both, one after the other"], 3)
            orders = ["reversed", "canonical"] if pick == 3 else [["reversed", "canonical"][pick - 1]]
            print("\n  Note: a deadlock is only noticed after PostgreSQL's deadlock_timeout (1 s by default), so that run pauses about a second.")
            ask("Press Enter to run, or q to cancel: ")
            reports = [run_deadlock_demo(o, isolation) for o in orders]
    except ExperimentError as e:
        print(f"\n  Cannot run this demo on the current data: {e}")
        return
    for rep in reports:
        print("\n".join(format_demo(rep)))


def crash_demo(s: Session) -> None:
    print("\nCrash demo: a client process is killed (SIGKILL) in the middle of a transaction, while it holds locks.")
    print("You will see what the server does with its locks and rows, and what the write-ahead log says about it.")
    locks = list(FLIGHT_LOCKS)
    lock = locks[choose("Locks taken by the doomed transaction (and by the one waiting behind it):", locks, locks.index("both") + 1) - 1]
    steps = {"flight_inserted": "right after the flight row is written (nothing else yet)",
             "departure_slot_inserted": "after the flight row and the DEPARTURE slot (the ARRIVAL slot is still missing)",
             "arrival_slot_inserted": "after all three rows, one step before COMMIT"}
    crash_at = CRASH_STEPS[choose("Kill the transaction:", [steps[k] for k in CRASH_STEPS], 2) - 1]
    ask("\nPress Enter to run, or q to cancel: ")
    try:
        print("\n".join(format_crash_demo(run_crash_demo(lock, crash_at))))
    except (ExperimentError, RuntimeError) as e:
        print(f"\n  Cannot run this demo: {e}")


def performance_run(s: Session) -> None:
    print("\nPerformance: how do isolation level and lock mode change throughput and latency as the number of workers grows?")
    print("A fixed number of transactions is split across the workers; some compete for a few shared records, the rest do not.")
    print("It saves a chart (and the raw numbers) in docs/performance/.")
    keys = list(PERF_SCENARIOS)
    scenario = keys[choose("Which workload?", ["Seat reservation (book_seat)", "Flight scheduling (schedule_flight)"]) - 1]
    levels = list(ISOLATION_LEVELS)
    what = choose("What do you want to compare?", ["Isolation levels (one line each)", "Lock modes (one line each, at one isolation level)"])
    if what == 1:
        isolations, locks = levels, ["none"]
    else:
        isolations = [levels[choose("Isolation level to hold fixed:", levels, levels.index(s.isolation) + 1) - 1]]
        locks = list(PERF_SCENARIOS[scenario].locks)
    loads = [[1, 2, 4], [1, 2, 4, 8, 16], [1, 2, 4, 8, 16, 32]]
    workers = loads[choose("Load levels (concurrent workers, one connection each):",
                           ["1, 2, 4  (quick)", "1, 2, 4, 8, 16", "1, 2, 4, 8, 16, 32"], 2) - 1]
    total = ask_int("\nTotal transactions per run", 800, 40, 5000)
    pct = [0.1, 0.3, 0.6][choose("Contention (share of requests that fight over a few shared records):",
                                  ["Low: 10%", "Medium: 30%", "High: 60%"], 2) - 1]
    reps = ask_int("Repetitions per point (the median is shown)", 3, 1, 10)
    runs = len(isolations) * len(locks) * len(workers) * reps
    print(f"\nReady: {runs} run(s), roughly {max(1, round(runs * 1.7 / 60))} minute(s) (varies by machine).")
    ask("Press Enter to start, or q to cancel: ")
    try:
        run_performance(scenario, workers, isolations, locks, total, pct, 4, reps)
    except ExperimentError as e:
        print(f"\n  Cannot run this workload on the current data: {e}")
    except ImportError:
        print("\n  Charting needs matplotlib: run  pip install -r requirements.txt  and try again.")
