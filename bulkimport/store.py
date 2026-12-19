"""Durable job and item state in SQLite (spec FR-1.1 to FR-1.3).

Every state change is committed immediately, so a crash at any point leaves a
record of exactly what happened to each item.
"""

import json
import sqlite3
import threading
import time
import uuid

# Job states
QUEUED = "QUEUED"
RUNNING = "RUNNING"
PAUSED = "PAUSED"
COMPLETED = "COMPLETED"
COMPLETED_WITH_ERRORS = "COMPLETED_WITH_ERRORS"
FAILED_JOB = "FAILED"
CANCELLED = "CANCELLED"
ROLLED_BACK = "ROLLED_BACK"

# Item states (ROLLED_BACK is an MVP addition so rollback is traceable per item)
PENDING = "PENDING"
IN_PROGRESS = "IN_PROGRESS"
SUCCEEDED = "SUCCEEDED"
FAILED = "FAILED"
SKIPPED = "SKIPPED"
QUARANTINED = "QUARANTINED"
ITEM_ROLLED_BACK = "ROLLED_BACK"

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    target TEXT NOT NULL,
    state TEXT NOT NULL,
    control TEXT NOT NULL DEFAULT 'run',
    options TEXT NOT NULL DEFAULT '{}',
    scanned INTEGER NOT NULL DEFAULT 0,
    created_at REAL,
    started_at REAL,
    ended_at REAL,
    heartbeat REAL,
    message TEXT
);
CREATE TABLE IF NOT EXISTS items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id TEXT NOT NULL,
    rel_path TEXT NOT NULL,
    size INTEGER,
    checksum TEXT,
    state TEXT NOT NULL,
    node_id TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    error_category TEXT,
    error_message TEXT,
    updated_at REAL,
    UNIQUE (job_id, rel_path)
);
CREATE INDEX IF NOT EXISTS idx_items_job_state ON items (job_id, state);
"""

JOB_COLUMNS = {
    "state", "control", "options", "scanned", "started_at", "ended_at", "message",
}
ITEM_COLUMNS = {
    "state", "node_id", "attempts", "checksum", "size", "error_category", "error_message",
}


class Store:
    def __init__(self, path):
        self.path = str(path)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            self.path, check_same_thread=False, timeout=30, isolation_level=None
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.executescript(SCHEMA)

    # -- helpers -----------------------------------------------------------
    def _all(self, sql, args=()):
        with self._lock:
            return [dict(r) for r in self._conn.execute(sql, args).fetchall()]

    def _one(self, sql, args=()):
        rows = self._all(sql, args)
        return rows[0] if rows else None

    def _exec(self, sql, args=()):
        with self._lock:
            return self._conn.execute(sql, args)

    @staticmethod
    def _job(row):
        if row is not None:
            row["options"] = json.loads(row["options"] or "{}")
        return row

    # -- jobs --------------------------------------------------------------
    def create_job(self, source, target, options):
        job_id = uuid.uuid4().hex[:12]
        now = time.time()
        self._exec(
            "INSERT INTO jobs (id, source, target, state, options, created_at, heartbeat)"
            " VALUES (?, ?, ?, ?, ?, ?, ?)",
            (job_id, source, target, QUEUED, json.dumps(options), now, now),
        )
        return job_id

    def get_job(self, job_id):
        return self._job(self._one("SELECT * FROM jobs WHERE id = ?", (job_id,)))

    def list_jobs(self):
        return [self._job(r) for r in self._all("SELECT * FROM jobs ORDER BY created_at DESC")]

    def set_job(self, job_id, **fields):
        bad = set(fields) - JOB_COLUMNS
        if bad:
            raise ValueError(f"unknown job fields: {bad}")
        if "options" in fields:
            fields["options"] = json.dumps(fields["options"])
        fields["heartbeat"] = time.time()
        cols = ", ".join(f"{k} = ?" for k in fields)
        self._exec(f"UPDATE jobs SET {cols} WHERE id = ?", (*fields.values(), job_id))

    def heartbeat(self, job_id):
        self._exec("UPDATE jobs SET heartbeat = ? WHERE id = ?", (time.time(), job_id))

    def active_jobs(self, source, target):
        return [
            self._job(r)
            for r in self._all(
                "SELECT * FROM jobs WHERE source = ? AND target = ? AND state IN (?, ?)",
                (source, target, QUEUED, RUNNING),
            )
        ]

    # -- items -------------------------------------------------------------
    def add_items(self, job_id, rows):
        """Insert (rel_path, size) rows; re-adding an existing path is a no-op."""
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN")
            try:
                self._conn.executemany(
                    "INSERT OR IGNORE INTO items (job_id, rel_path, size, state, updated_at)"
                    " VALUES (?, ?, ?, ?, ?)",
                    [(job_id, rel, size, PENDING, now) for rel, size in rows],
                )
                self._conn.execute("COMMIT")
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise

    def next_batch(self, job_id, n):
        return self._all(
            "SELECT * FROM items WHERE job_id = ? AND state = ? ORDER BY id LIMIT ?",
            (job_id, PENDING, n),
        )

    def update_item(self, item_id, **fields):
        bad = set(fields) - ITEM_COLUMNS
        if bad:
            raise ValueError(f"unknown item fields: {bad}")
        fields["updated_at"] = time.time()
        cols = ", ".join(f"{k} = ?" for k in fields)
        self._exec(f"UPDATE items SET {cols} WHERE id = ?", (*fields.values(), item_id))

    def counts(self, job_id):
        rows = self._all(
            "SELECT state, COUNT(*) AS n FROM items WHERE job_id = ? GROUP BY state", (job_id,)
        )
        return {r["state"]: r["n"] for r in rows}

    def error_counts(self, job_id):
        rows = self._all(
            "SELECT error_category AS c, COUNT(*) AS n FROM items"
            " WHERE job_id = ? AND state = ? GROUP BY error_category",
            (job_id, FAILED),
        )
        return {r["c"] or "unknown": r["n"] for r in rows}

    def items(self, job_id, state=None, limit=1000, offset=0):
        if state:
            return self._all(
                "SELECT * FROM items WHERE job_id = ? AND state = ? ORDER BY id LIMIT ? OFFSET ?",
                (job_id, state, limit, offset),
            )
        return self._all(
            "SELECT * FROM items WHERE job_id = ? ORDER BY id LIMIT ? OFFSET ?",
            (job_id, limit, offset),
        )

    def reset_items(self, job_id, from_state, to_state, clear_errors=False):
        extra = ", error_category = NULL, error_message = NULL" if clear_errors else ""
        self._exec(
            f"UPDATE items SET state = ?, updated_at = ?{extra} WHERE job_id = ? AND state = ?",
            (to_state, time.time(), job_id, from_state),
        )
