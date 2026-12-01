"""Apply db/*.sql in filename order.

    python scripts/init_db.py --reset   # drop and recreate the public schema, then apply (normal use)
    python scripts/init_db.py           # apply only; fails if the tables already exist
"""
import argparse
import sys
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from afms.db import connect  # noqa: E402

DB_DIR = Path(__file__).resolve().parent.parent / "db"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--reset", action="store_true", help="drop and recreate the public schema first")
    args = parser.parse_args()

    try:
        with connect() as conn:  # one transaction: commits on success, rolls back on exception
            if args.reset:
                conn.execute("DROP SCHEMA public CASCADE")
                conn.execute("CREATE SCHEMA public")
                print("reset: public schema recreated")
            for path in sorted(DB_DIR.glob("*.sql")):
                conn.execute(path.read_text())
                print(f"applied: {path.name}")
    except (psycopg.errors.DuplicateTable, psycopg.errors.DuplicateObject):
        sys.exit("Schema already exists. Re-run with --reset to rebuild it (this deletes all data).")


if __name__ == "__main__":
    main()
