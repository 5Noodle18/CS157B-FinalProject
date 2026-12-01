"""One interactive session = one long-lived database connection plus the chosen settings."""
from dataclasses import dataclass, field

import psycopg

from afms.db import ISOLATION_LEVELS, connect


@dataclass
class Session:
    isolation: str = "READ COMMITTED"
    seat_lock: str = "none"        # book_seat lock mode
    aircraft_lock: str = "none"    # schedule_flight lock mode
    conn: psycopg.Connection | None = field(default=None, repr=False)

    def reconnect(self) -> None:
        self.close()
        self.conn = connect(isolation=self.isolation)

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    def describe(self) -> str:
        info = self.conn.info
        return (f"{info.dbname} @ {info.host}:{info.port}, isolation {self.isolation}, "
                f"book_seat lock={self.seat_lock}, schedule_flight lock={self.aircraft_lock}")


ISOLATIONS = list(ISOLATION_LEVELS)
