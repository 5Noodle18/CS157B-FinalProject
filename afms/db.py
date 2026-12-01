"""Connection helper shared by all scripts, transactions and experiments."""
import os

import psycopg  # pyright: ignore[reportMissingImports]
from dotenv import load_dotenv # pyright: ignore[reportMissingImports]
from psycopg import IsolationLevel # pyright: ignore[reportMissingImports]

load_dotenv()

ISOLATION_LEVELS = {
    "READ COMMITTED": IsolationLevel.READ_COMMITTED,
    "REPEATABLE READ": IsolationLevel.REPEATABLE_READ,
    "SERIALIZABLE": IsolationLevel.SERIALIZABLE,
}


def database_url() -> str:
    url = os.environ.get("DATABASE_URL")
    if not url:
        raise RuntimeError("DATABASE_URL is not set. Copy .env.example to .env.")
    return url


def connect(isolation: str = "READ COMMITTED", autocommit: bool = False) -> psycopg.Connection:
    """Open an independent connection.

    Each call returns a new connection (a new Postgres backend), so concurrent
    experiments get one connection per simulated client. With autocommit=False
    a transaction begins implicitly on the first statement and ends with
    commit() or rollback().
    """
    conn = psycopg.connect(database_url(), autocommit=autocommit)
    if not autocommit:
        conn.isolation_level = ISOLATION_LEVELS[isolation]
    return conn
