"""Environment smoke test. Requires the database to be up and initialized."""
from afms.db import ISOLATION_LEVELS, connect


def test_can_connect():
    with connect() as conn:
        assert conn.execute("SELECT 1").fetchone() == (1,)


def test_btree_gist_installed():
    with connect() as conn:
        row = conn.execute("SELECT 1 FROM pg_extension WHERE extname = 'btree_gist'").fetchone()
        assert row is not None, "run: python scripts/init_db.py"


def test_isolation_levels_apply():
    for name in ISOLATION_LEVELS:
        with connect(isolation=name) as conn:
            shown = conn.execute("SHOW transaction_isolation").fetchone()[0]
            assert shown == name.lower()
