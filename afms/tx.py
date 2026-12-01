"""Shared transaction plumbing: result type and the commit/rollback runner.

Every business transaction runs as exactly one database transaction on a connection
the caller owns (so the caller chooses the isolation level via afms.db.connect).
The outcome is one of three kinds, which is also what the benchmarks will count:

  COMMITTED  the transaction committed.
  REJECTED   a business rule failed (deterministic; retrying will not help).
  ABORTED    PostgreSQL aborted it because of concurrency (serialization failure or
             deadlock); retrying may succeed.
"""
from dataclasses import dataclass, field
from typing import Callable

import psycopg
from psycopg import errors

COMMITTED, REJECTED, ABORTED = "COMMITTED", "REJECTED", "ABORTED"


@dataclass(frozen=True)
class TxResult:
    status: str                       # COMMITTED | REJECTED | ABORTED
    reason: str = "OK"                # e.g. SEAT_TAKEN, SLOT_CONFLICT, SERIALIZATION_FAILURE
    data: dict = field(default_factory=dict)  # ids created, on success

    @property
    def ok(self) -> bool:
        return self.status == COMMITTED

    @property
    def retryable(self) -> bool:
        return self.status == ABORTED


class Rejected(Exception):
    """Raised inside a transaction body when a business rule fails."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def run_transaction(
    conn: psycopg.Connection,
    body: Callable[[psycopg.Connection], dict],
    constraint_reasons: dict[str, str] | None = None,
    exclusion_reason: str | None = None,
) -> TxResult:
    """BEGIN (implicit) -> body -> COMMIT, or ROLLBACK and classify the failure.

    constraint_reasons maps a UNIQUE constraint name to a rejection reason; those are the
    database backstops that fire when a pre-check passed but a concurrent transaction won.
    Anything not expected here is rolled back and re-raised, never swallowed.
    """
    constraint_reasons = constraint_reasons or {}
    try:
        data = body(conn)
        conn.commit()
        return TxResult(COMMITTED, "OK", data)
    except Rejected as e:
        conn.rollback()
        return TxResult(REJECTED, e.reason)
    except errors.SerializationFailure:
        conn.rollback()
        return TxResult(ABORTED, "SERIALIZATION_FAILURE")
    except errors.DeadlockDetected:
        conn.rollback()
        return TxResult(ABORTED, "DEADLOCK")
    except errors.UniqueViolation as e:
        conn.rollback()
        reason = constraint_reasons.get(e.diag.constraint_name or "")
        if reason is None:
            raise
        return TxResult(REJECTED, reason)
    except errors.ExclusionViolation:
        conn.rollback()
        if exclusion_reason is None:
            raise
        return TxResult(REJECTED, exclusion_reason)
    except BaseException:
        conn.rollback()
        raise
