"""Run the v_integrity_check view. Reused by the seed script, tests and (later) experiments."""
import psycopg

TABLES = ["airport", "aircraft", "seat", "passenger", "flight", "airport_slot", "reservation"]


def check(conn: psycopg.Connection) -> dict[str, int]:
    rows = conn.execute("SELECT check_name, violations FROM v_integrity_check").fetchall()
    return {name: int(n) for name, n in rows}


def total_violations(conn: psycopg.Connection) -> int:
    return sum(check(conn).values())


def row_counts(conn: psycopg.Connection) -> dict[str, int]:
    """Row counts read from the database itself (not from what a script believes it loaded)."""
    return {t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in TABLES}
