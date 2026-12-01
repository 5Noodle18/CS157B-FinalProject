"""Print every integrity check. Exits 1 if any rule is violated.

    python scripts/verify_integrity.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from afms.db import connect 
from afms.integrity import check, row_counts 


def main() -> int:
    with connect() as conn:
        counts, results = row_counts(conn), check(conn)
    print("rows: " + ", ".join(f"{t}={n}" for t, n in counts.items()))
    if counts["flight"] == 0 or counts["reservation"] == 0:
        print("WARNING: flight/reservation tables are empty, so every check below is vacuous. "
              "Run: python scripts/generate_data.py --reset")
        return 1
    for name, n in results.items():
        print(f"{'OK  ' if n == 0 else 'FAIL'} {name}: {n}")
    return 1 if any(results.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
