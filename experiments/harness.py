"""Run N workers at the same instant, each on its own database connection."""
import threading
import time
from typing import Callable

from afms.db import connect
from afms.tx import TxResult


def run_workers(n: int, job: Callable[..., TxResult], isolation: str) -> list[tuple[TxResult, float]]:
    """job(conn, i) is called in n threads released together by a barrier.

    Every worker opens its own connection (its own PostgreSQL backend) first, then waits at the
    barrier, so the transactions start together. Returns (result, latency_ms) per worker in worker
    order; latency covers the transaction only, not connecting. Raises if any worker crashed.
    """
    barrier = threading.Barrier(n)
    slots: list = [None] * n

    def worker(i: int) -> None:
        try:
            conn = connect(isolation=isolation)
        except BaseException as e:
            slots[i] = e
            barrier.abort()
            return
        try:
            barrier.wait(timeout=30)
            started = time.perf_counter()
            result = job(conn, i)
            slots[i] = (result, (time.perf_counter() - started) * 1000)
        except BaseException as e:
            slots[i] = e
        finally:
            conn.close()

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=120)
    failures = [(i, s) for i, s in enumerate(slots) if not isinstance(s, tuple)]
    if failures:
        raise RuntimeError(f"{len(failures)} worker(s) failed: {failures[:3]}")
    return slots


def format_table(headers, rows, indent="  ") -> list[str]:
    cells = [[str(c) for c in r] for r in rows]
    widths = [max([len(str(h))] + [len(r[i]) for r in cells]) for i, h in enumerate(headers)]
    out = [indent + "  ".join(str(h).ljust(w) for h, w in zip(headers, widths)),
           indent + "  ".join("-" * w for w in widths)]
    out += [indent + "  ".join(c.ljust(w) for c, w in zip(r, widths)) for r in cells]
    return out
