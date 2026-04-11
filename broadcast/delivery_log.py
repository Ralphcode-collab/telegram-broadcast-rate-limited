"""SQLite-backed delivery log for resumable broadcasts.

Uses a single file. Concurrent writers within one process are safe (sqlite3
serialises). Cross-process is not supported — run one broadcast worker
per broadcast_id.
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

_SCHEMA = """
CREATE TABLE IF NOT EXISTS delivery_log (
    broadcast_id  TEXT NOT NULL,
    user_id       INTEGER NOT NULL,
    status        TEXT NOT NULL,
    attempted_at  TEXT NOT NULL,
    PRIMARY KEY (broadcast_id, user_id)
);
CREATE INDEX IF NOT EXISTS ix_delivery_log_broadcast
    ON delivery_log (broadcast_id);
"""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class DeliveryLog:
    def __init__(self, db_path: str | Path) -> None:
        self._path = str(db_path)
        with self._connect() as c:
            c.executescript(_SCHEMA)

    @contextmanager
    def _connect(self):
        conn = sqlite3.connect(self._path, isolation_level=None)  # autocommit
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            yield conn
        finally:
            conn.close()

    def already_attempted(self, broadcast_id: str, user_id: int) -> bool:
        with self._connect() as c:
            row = c.execute(
                "SELECT 1 FROM delivery_log WHERE broadcast_id=? AND user_id=? LIMIT 1",
                (broadcast_id, user_id),
            ).fetchone()
            return row is not None

    def filter_pending(
        self, broadcast_id: str, user_ids: Iterable[int]
    ) -> list[int]:
        ids = list(user_ids)
        if not ids:
            return []
        with self._connect() as c:
            placeholders = ",".join("?" for _ in ids)
            rows = c.execute(
                f"SELECT user_id FROM delivery_log "
                f"WHERE broadcast_id=? AND user_id IN ({placeholders})",
                (broadcast_id, *ids),
            ).fetchall()
            done = {r[0] for r in rows}
            return [uid for uid in ids if uid not in done]

    def record(self, broadcast_id: str, user_id: int, status: str) -> None:
        with self._connect() as c:
            c.execute(
                "INSERT OR IGNORE INTO delivery_log "
                "(broadcast_id, user_id, status, attempted_at) "
                "VALUES (?, ?, ?, ?)",
                (broadcast_id, user_id, status, _utc_now_iso()),
            )

    def stats(self, broadcast_id: str) -> dict[str, int]:
        with self._connect() as c:
            rows = c.execute(
                "SELECT status, COUNT(*) FROM delivery_log "
                "WHERE broadcast_id=? GROUP BY status",
                (broadcast_id,),
            ).fetchall()
            return {status: count for status, count in rows}
