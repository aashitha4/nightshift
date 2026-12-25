"""The control plane's durable memory: proposals, approvals, writes and configuration changes, in SQLite.

A write is journaled before it is made ("started") and after ("done"), each with a full sync. Whatever dies in
between, the next process finds the row and settles it instead of writing again.
"""

from __future__ import annotations

import json
import os
import secrets
import signal
import sqlite3
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

SCHEMA = """
CREATE TABLE IF NOT EXISTS secrets(name TEXT PRIMARY KEY, value BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS proposals(proposal_id TEXT PRIMARY KEY, tenant TEXT, incident TEXT, body TEXT, at REAL);
CREATE TABLE IF NOT EXISTS approvals(proposal_id TEXT PRIMARY KEY, approver TEXT, approval TEXT, at REAL);
CREATE TABLE IF NOT EXISTS actions(key TEXT PRIMARY KEY, tenant TEXT, incident TEXT, proposal_id TEXT, action TEXT,
  service TEXT, params TEXT, status TEXT, approver TEXT, started_at REAL, finished_at REAL, result TEXT);
CREATE TABLE IF NOT EXISTS changes(change_id TEXT PRIMARY KEY, tenant TEXT, service TEXT, ref TEXT, applied_at REAL,
  rolled_back_at REAL);
CREATE TABLE IF NOT EXISTS evidence(tenant TEXT, id TEXT, body TEXT, PRIMARY KEY(tenant, id));
"""


def crashpoint(name: str) -> None:
    """Kill this process on the spot when NIGHTSHIFT_CRASH_AT names this point. Used by the resilience suite."""
    if os.environ.get("NIGHTSHIFT_CRASH_AT") == name:
        os.kill(os.getpid(), getattr(signal, "SIGKILL", 9))


class WriteLimitError(RuntimeError):
    """Another write for the same incident got there first."""


class Journal:
    def __init__(self, path: Path | str = ":memory:", clock: Callable[[], float] = time.time):
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.clock, self.path = clock, str(path)
        self._lock, self._writing = threading.RLock(), threading.Lock()
        self._db = sqlite3.connect(str(path), check_same_thread=False, isolation_level=None, timeout=30)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.executescript(SCHEMA)

    def close(self) -> None:
        self._db.close()

    @contextmanager
    def exclusive(self, timeout_s: float = 900.0) -> Iterator[None]:
        """One writer at a time, across threads and processes sharing this journal. It is an operating-system file
        lock (SQLite's), so a writer that is killed lets go of it at once."""
        with self._writing:
            if self.path == ":memory:":
                yield
                return
            lock = sqlite3.connect(self.path + ".lock", isolation_level=None, timeout=timeout_s)
            try:
                lock.execute("BEGIN EXCLUSIVE")
                yield
            finally:
                lock.close()

    def _one(self, sql: str, *args: Any) -> dict[str, Any] | None:
        with self._lock:
            row = self._db.execute(sql, args).fetchone()
        return dict(row) if row else None

    def _run(self, sql: str, *args: Any) -> None:
        with self._lock:
            self._db.execute(sql, args)

    def secret(self, name: str) -> bytes:
        """A random key that outlives the process, so an approval given before a crash still checks out after it."""
        self._run("INSERT OR IGNORE INTO secrets VALUES (?, ?)", name, secrets.token_bytes(32))
        row = self._one("SELECT value FROM secrets WHERE name = ?", name)
        assert row is not None
        return bytes(row["value"])

    # ------------------------------------------------------------------ proposals and approvals
    def save_proposal(self, p: dict[str, Any]) -> None:
        self._run("INSERT OR IGNORE INTO proposals VALUES (?, ?, ?, ?, ?)", p["proposal_id"], p["tenant"],
                  p["incident"], json.dumps(p, sort_keys=True), self.clock())

    def proposal(self, proposal_id: str, tenant: str) -> dict[str, Any] | None:
        row = self._one("SELECT body FROM proposals WHERE proposal_id = ? AND tenant = ?", proposal_id, tenant)
        return json.loads(row["body"]) if row else None

    def save_approval(self, proposal_id: str, approver: str, approval: str) -> None:
        self._run("INSERT OR REPLACE INTO approvals VALUES (?, ?, ?, ?)", proposal_id, approver, approval,
                  self.clock())

    def approval(self, proposal_id: str) -> str | None:
        row = self._one("SELECT approval FROM approvals WHERE proposal_id = ?", proposal_id)
        return row["approval"] if row else None

    # ------------------------------------------------------------------ evidence that was served
    def save_evidence(self, tenant: str, items: list[dict[str, Any]]) -> None:
        """Keep served evidence, so what an agent cites still checks out after the server restarts."""
        with self._lock:
            self._db.execute("BEGIN")
            self._db.executemany("INSERT OR REPLACE INTO evidence VALUES (?, ?, ?)",
                                 [(tenant, e["id"], json.dumps(e, sort_keys=True)) for e in items])
            self._db.execute("COMMIT")

    def evidence(self, tenant: str, evidence_id: str) -> dict[str, Any] | None:
        row = self._one("SELECT body FROM evidence WHERE tenant = ? AND id = ?", tenant, evidence_id)
        return json.loads(row["body"]) if row else None

    # ------------------------------------------------------------------ writes
    def action(self, key: str) -> dict[str, Any] | None:
        row = self._one("SELECT * FROM actions WHERE key = ?", key)
        if row:
            row["params"] = json.loads(row["params"])
            row["result"] = json.loads(row["result"]) if row["result"] else None
        return row

    def begin(self, key: str, proposal: dict[str, Any], params: dict[str, Any], approver: str,
              max_writes: int | None) -> bool:
        """Journal the intent to write. False if this very write is already journaled. The per-incident limit is
        checked in the same transaction, so two processes can't both be the first write."""
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                if self._db.execute("SELECT 1 FROM actions WHERE key = ?", (key,)).fetchone():
                    self._db.execute("COMMIT")
                    return False
                n = self._db.execute("SELECT COUNT(*) FROM actions WHERE tenant = ? AND incident = ?",
                                     (proposal["tenant"], proposal["incident"])).fetchone()[0]
                if max_writes is not None and n >= max_writes:
                    raise WriteLimitError(f"{n} write(s) already journaled for this incident")
                self._db.execute("INSERT INTO actions VALUES (?, ?, ?, ?, ?, ?, ?, 'started', ?, ?, NULL, NULL)",
                                 (key, proposal["tenant"], proposal["incident"], proposal["proposal_id"],
                                  proposal["action"], proposal["service"], json.dumps(params, sort_keys=True),
                                  approver, self.clock()))
                self._db.execute("COMMIT")
                return True
            except BaseException:
                if self._db.in_transaction:
                    self._db.execute("ROLLBACK")
                raise

    def finish(self, key: str, status: str, result: dict[str, Any]) -> None:
        self._run("UPDATE actions SET status = ?, finished_at = ?, result = ? WHERE key = ?", status, self.clock(),
                  json.dumps(result, sort_keys=True), key)

    def writes(self, tenant: str, incident: str, but: str = "") -> int:
        row = self._one("SELECT COUNT(*) AS n FROM actions WHERE tenant = ? AND incident = ? AND key != ?", tenant,
                        incident, but)
        return int(row["n"]) if row else 0

    def last_write(self, tenant: str, service: str, but: str = "") -> float | None:
        row = self._one("SELECT MAX(started_at) AS t FROM actions WHERE tenant = ? AND service = ? AND key != ?",
                        tenant, service, but)
        return row["t"] if row else None

    # ------------------------------------------------------------------ configuration changes
    def record_change(self, tenant: str, change_id: str, service: str, ref: dict[str, Any]) -> None:
        """A configuration change went in. The control plane knows what it touched; the agent only ever sees the
        opaque id in recent_changes."""
        self._run("INSERT OR REPLACE INTO changes VALUES (?, ?, ?, ?, ?, NULL)", change_id, tenant, service,
                  json.dumps(ref, sort_keys=True), self.clock())

    def latest_change(self, tenant: str, service: str) -> dict[str, Any] | None:
        row = self._one("SELECT * FROM changes WHERE tenant = ? AND service = ? AND rolled_back_at IS NULL "
                        "ORDER BY applied_at DESC LIMIT 1", tenant, service)
        return {**row, "ref": json.loads(row["ref"])} if row else None

    def change(self, change_id: str) -> dict[str, Any] | None:
        row = self._one("SELECT * FROM changes WHERE change_id = ?", change_id)
        return {**row, "ref": json.loads(row["ref"])} if row else None

    def mark_rolled_back(self, change_id: str) -> None:
        self._run("UPDATE changes SET rolled_back_at = ? WHERE change_id = ? AND rolled_back_at IS NULL",
                  self.clock(), change_id)
