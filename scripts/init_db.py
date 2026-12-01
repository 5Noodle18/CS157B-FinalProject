"""Apply db/*.sql in filename order.

    python scripts/init_db.py           # apply files in order
    python scripts/init_db.py --reset   # drop and recreate the public schema first
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from afms.db import connect  

DB_DIR = Path(__file__).resolve().parent.parent / "db"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--reset", action="store_true", help="drop and recreate the public schema first")
    args = parser.parse_args()

    with connect() as conn:  # commits on success, rolls back on exception
        if args.reset:
            conn.execute("DROP SCHEMA public CASCADE")
            conn.execute("CREATE SCHEMA public")
            print("reset: public schema recreated")
        for path in sorted(DB_DIR.glob("*.sql")):
            conn.execute(path.read_text())
            print(f"applied: {path.name}")


if __name__ == "__main__":
    main()
