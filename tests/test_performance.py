"""Phase 5: performance workloads, summaries and charts (experiments/performance.py)."""
import csv
import json
import random

import pytest

from afms.db import ISOLATION_LEVELS, connect
from afms.integrity import row_counts
from experiments import performance as perf
from experiments.concurrency import ExperimentError

ISOLATIONS = list(ISOLATION_LEVELS)


@pytest.fixture(autouse=True)
def need_seed():
    with connect() as c:
        if c.execute("SELECT COUNT(*) FROM flight").fetchone()[0] == 0:
            pytest.skip("no seed data: run python scripts/generate_data.py --reset")


@pytest.fixture
def untouched():
    with connect() as c:
        before = row_counts(c)
    yield
    with connect() as c:
        assert row_counts(c) == before


def build(scenario, workers=4, per_worker=15, contention=0.3, hot=4, seed=157):
    ctl = connect(autocommit=True)
    return ctl, perf.SCENARIOS[scenario].build(ctl, workers, per_worker, contention, hot, random.Random(seed))


@pytest.mark.parametrize("scenario", ["seat", "schedule"])
def test_expected_commits_oracle_is_exact_when_run_one_at_a_time(untouched, scenario):
    """If the oracle is right, running every request sequentially on one connection commits exactly `expected`."""
    ctl, wl = build(scenario)
    try:
        with connect() as conn:
            committed = sum(wl.call(conn, r, "none").ok for row in wl.requests for r in row)
        assert committed == wl.expected
    finally:
        wl.cleanup(ctl)
        ctl.close()


@pytest.mark.parametrize("scenario", ["seat", "schedule"])
def test_builders_are_deterministic_and_well_formed(untouched, scenario):
    ctl, a = build(scenario, seed=5)
    _, b = build(scenario, seed=5)
    _, c = build(scenario, seed=6)
    ctl.close()
    assert a.requests == b.requests and a.expected == b.expected
    assert a.requests != c.requests
    assert [len(r) for r in a.requests] == [15] * 4
    assert a.hot_requests >= a.hot_targets_hit and a.expected <= 60


def test_seat_requests_use_distinct_passengers_and_private_seats(untouched):
    ctl, wl = build("seat", workers=4, per_worker=20)
    ctl.close()
    flat = [r for row in wl.requests for r in row]
    assert len({r[0] for r in flat}) == len(flat)                       # nobody books twice
    hot = {}
    for _, f, s in flat:
        hot[(f, s)] = hot.get((f, s), 0) + 1
    assert sum(1 for n in hot.values() if n > 1) <= 4                  # only the shared hot seats are requested more than once


@pytest.mark.parametrize("scenario", ["seat", "schedule"])
def test_read_committed_matches_the_oracle_under_real_concurrency(untouched, scenario):
    r = perf.run_config(scenario, 4, 20, 0.3, 4, "READ COMMITTED", "none", retries=3, seed=21)
    assert r.violations == {} and r.restored
    assert r.committed == r.expected                                   # nothing lost, nothing extra
    assert r.committed + r.rejected + r.aborted == r.n_tx == 80
    assert r.throughput > 0 and r.mean_ms > 0 and r.p95_ms >= min(r.latencies_ms)


@pytest.mark.parametrize("scenario", ["seat", "schedule"])
@pytest.mark.parametrize("isolation", ISOLATIONS)
def test_every_isolation_level_stays_correct_even_when_it_loses_work(untouched, scenario, isolation):
    r = perf.run_config(scenario, 4, 15, 0.5, 3, isolation, "none", retries=2, seed=22)
    assert r.violations == {} and r.restored
    assert r.committed <= r.expected                                   # aborts can lose commits, never invent them
    assert r.committed + r.rejected + r.aborted == r.n_tx


def test_zero_contention_means_nothing_is_rejected(untouched):
    r = perf.run_config("seat", 4, 15, 0.0, 4, "READ COMMITTED", "none", seed=23)
    assert r.expected == 60 and r.committed == 60 and r.rejected == 0


def test_full_contention_commits_one_winner_per_hot_record(untouched):
    r = perf.run_config("seat", 4, 15, 1.0, 2, "READ COMMITTED", "none", seed=24)
    assert r.committed == r.expected <= 2
    assert r.rejected == r.n_tx - r.committed


@pytest.mark.parametrize("kwargs", [dict(workers=0), dict(workers=41), dict(per_worker=0), dict(contention=1.5), dict(hot_n=0),
                                    dict(retries=11), dict(isolation="SNAPSHOT"), dict(lock="table")])
def test_bad_arguments_are_refused(kwargs):
    args = dict(scenario="seat", workers=2, per_worker=5, contention=0.3, hot_n=2, isolation="READ COMMITTED", lock="none") | kwargs
    with pytest.raises(ValueError):
        perf.run_config(**args)


def test_schedule_workload_refuses_more_workers_than_aircraft():
    ctl = connect(autocommit=True)
    try:
        with pytest.raises(ExperimentError):
            perf.SCENARIOS["schedule"].build(ctl, 10_000, 1, 0.3, 2, random.Random(1))
    finally:
        ctl.close()


def test_summary_uses_medians_and_formats(untouched):
    runs = [perf.run_config("seat", 2, 10, 0.3, 2, "READ COMMITTED", "none", seed=30 + i) for i in range(3)]
    row = perf.summarize(runs)
    assert row["reps"] == 3 and row["workers"] == 2 and row["throughput_min"] <= row["throughput"] <= row["throughput_max"]
    assert row["violations"] == 0 and row["all_restored"]
    text = "\n".join(perf.format_summary([row]))
    assert "commits/s" in text and "lost to aborts" in text and "READ COMMITTED" in text


def test_sweep_keeps_total_work_constant_across_worker_counts(untouched):
    rows = perf.run_sweep("seat", [1, 2, 4], ["READ COMMITTED"], ["none"], total=60, reps=1)
    assert [r["workers"] for r in rows] == [1, 2, 4]
    assert all(r["tx_per_run"] == 60 for r in rows)


def test_run_performance_saves_chart_csv_and_json_with_identifying_names(untouched, tmp_path):
    pytest.importorskip("matplotlib")
    lines = []
    rows, paths = perf.run_performance("seat", [1, 2], list(ISOLATIONS), ["none"], total=40, contention=0.3, hot_n=3, reps=1,
                                       out_dir=tmp_path, out=lines.append)
    name = paths["chart"].name
    assert name.startswith("seat_w1-2_rc-rr-ser_lock-none_c30_") and name.endswith(".png")
    assert paths["chart"].read_bytes()[:8] == b"\x89PNG\r\n\x1a\n" and paths["chart"].stat().st_size > 5000
    with paths["csv"].open() as f:
        table = list(csv.DictReader(f))
    assert len(table) == 6 and {"throughput", "p95_ms", "mean_ms", "isolation", "workers"} <= set(table[0])
    saved = json.loads(paths["json"].read_text())
    assert saved["config"]["scenario"] == "seat" and saved["config"]["workers"] == [1, 2] and saved["config"]["total_tx"] == 40
    assert saved["config"]["server"] and saved["config"]["seed"] == 157
    assert any("saved chart" in line for line in lines)


def test_lock_comparison_chart_is_drawn(untouched, tmp_path):
    pytest.importorskip("matplotlib")
    rows = [dict(scenario="schedule", isolation="READ COMMITTED", lock=lock, workers=w, throughput=500 - 10 * w, throughput_min=450 - 10 * w,
                 throughput_max=550 - 10 * w, mean_ms=1.0 * w, p95_ms=2.0 * w, violations=0)
            for lock in ("none", "slots", "both") for w in (1, 4, 16)]
    config = dict(scenario="schedule", total_tx=800, contention=0.3, hot_targets=4, retries=3, reps=3, seed=157, server="16.0", cpus=4,
                  timestamp="2026-12-02 10:00:00")
    path = perf.make_chart(rows, config, tmp_path / "locks.png")
    assert path.exists() and path.stat().st_size > 5000


@pytest.mark.parametrize("argv", [
    ["--scenario", "seat", "--workers", "0,4"], ["--scenario", "seat", "--workers", "a,b"], ["--scenario", "seat", "--isolation", "snapshot"],
    ["--scenario", "seat", "--lock", "slots"], ["--scenario", "seat", "--total", "5"], ["--scenario", "seat", "--workers", "16", "--total", "10"],
])
def test_cli_rejects_bad_input_cleanly(argv, capsys):
    assert perf.main(argv) == 2
    assert capsys.readouterr().out.startswith("error:")


def test_chart_text_stays_inside_the_figure_even_for_long_settings():
    """Regression: a wide font once clipped the subtitle off both edges of the saved chart."""
    pytest.importorskip("matplotlib")
    import matplotlib.pyplot as plt
    rows = [dict(scenario="schedule", isolation=iso, lock=lock, workers=w, throughput=300.0 + w, throughput_min=250.0, throughput_max=350.0,
                 mean_ms=1.0 * w, p95_ms=2.0 * w, violations=0)
            for iso in ISOLATIONS for lock in ("none", "aircraft", "slots", "both") for w in (1, 2, 4, 8, 16, 32)]
    config = dict(scenario="schedule", total_tx=20000, contention=0.6, hot_targets=50, retries=10, reps=10, seed=987654, server="16.16 (Ubuntu 16.16-0ubuntu0.24.04.1)",
                  cpus=128, timestamp="2026-12-02 21:33:37")
    fig = perf.build_figure(rows, config)
    fig.canvas.draw()
    renderer = fig.canvas.get_renderer()
    for text in [fig._suptitle, *fig.texts]:
        box = text.get_window_extent(renderer)
        assert box.x0 >= 0 and box.x1 <= fig.bbox.x1 and box.y0 >= 0 and box.y1 <= fig.bbox.y1, f"clipped: {text.get_text()[:50]!r}"
    plt.close(fig)
