"""Tiny terminal helpers: prompts, tables, seat-map rendering, date parsing."""
import re
from datetime import datetime, timezone


class Back(Exception):
    """The user typed 'q' to leave the current dialogue."""


def ask(prompt: str) -> str:
    answer = input(prompt).strip()
    if answer.lower() == "q":
        raise Back
    return answer


def table(headers, rows) -> None:
    cells = [[str(c) for c in r] for r in rows]
    widths = [max(len(str(h)), *(len(r[i]) for r in cells)) if cells else len(str(h)) for i, h in enumerate(headers)]
    print("  " + "  ".join(str(h).ljust(w) for h, w in zip(headers, widths)))
    print("  " + "  ".join("-" * w for w in widths))
    for r in cells:
        print("  " + "  ".join(c.ljust(w) for c, w in zip(r, widths)))


def fmt(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M")


def parse_utc(text: str) -> datetime | None:
    """'2027-01-05 14:30' (UTC) -> aware datetime, or None if it does not parse."""
    try:
        return datetime.strptime(text, "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def render_seat_map(seats) -> list[str]:
    """seats: (seat_id, seat_number, occupied). Free seats show their number; occupied show XXX."""
    rows: dict[int, dict[str, tuple[str, bool]]] = {}
    for _, number, occupied in seats:
        m = re.fullmatch(r"(\d+)([A-Z])", number)
        rows.setdefault(int(m[1]), {})[m[2]] = (number, occupied)
    letters = sorted({letter for r in rows.values() for letter in r})
    aisle = len(letters) // 2 if len(letters) == 6 else None

    def line(label, cells):
        out = f"{label:>4}  "
        for i, cell in enumerate(cells):
            out += ("  |  " if aisle is not None and i == aisle else "") + cell.center(4)
        return out.rstrip()

    lines = [line("Row", letters)]
    for row in sorted(rows):
        cells = []
        for letter in letters:
            number, occupied = rows[row].get(letter, ("", False))
            cells.append("XXX" if occupied else number)
        lines.append(line(row, cells))
    return lines


def ask_int(prompt: str, default: int, lo: int, hi: int) -> int:
    while True:
        answer = ask(f"{prompt} [{default}]: ")
        if answer == "":
            return default
        if answer.isdigit() and lo <= int(answer) <= hi:
            return int(answer)
        print(f"  Please enter a number from {lo} to {hi}, or press Enter for {default}.")


def choose(title: str, options: list[str], default: int = 1) -> int:
    """Print a numbered menu and return the 1-based choice (Enter = default)."""
    print(f"\n{title}")
    for i, option in enumerate(options, 1):
        print(f"  {i}) {option}" + ("   (default)" if i == default else ""))
    return ask_int("Choose", default, 1, len(options))
