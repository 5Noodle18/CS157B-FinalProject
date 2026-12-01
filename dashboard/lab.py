"""Dashboard front end for the concurrency experiments (same code the CLI runs)."""
from afms.db import ISOLATION_LEVELS
from experiments.concurrency import SCENARIOS, ExperimentError, run_experiment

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
    runs = len(isolations) * len(locks) * trials
    print(f"\nReady: {workers} workers x {len(isolations)} isolation level(s) x {len(locks)} lock mode(s) x {trials} trial(s) = {runs} run(s).")
    ask("Press Enter to start, or q to cancel: ")
    try:
        run_experiment(scenario, workers, isolations, locks, trials)
    except ExperimentError as e:
        print(f"\n  Cannot run this experiment on the current data: {e}")
