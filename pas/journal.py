from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import uuid
from pathlib import Path
from typing import Any

from .http_client import redact_url
from .models import Batch, FetchFailure, utc_now


SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    status TEXT NOT NULL,
    config_fingerprint TEXT NOT NULL,
    sources_requested TEXT NOT NULL,
    success_count INTEGER NOT NULL DEFAULT 0,
    skipped_count INTEGER NOT NULL DEFAULT 0,
    failed_count INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS operations (
    operation_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    source_name TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    rows_loaded INTEGER NOT NULL,
    bytes_written INTEGER NOT NULL,
    checksum TEXT,
    target_path TEXT,
    http_status INTEGER,
    error_type TEXT,
    error_message TEXT,
    source_url TEXT,
    details TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_operations_run ON operations(run_id);
CREATE TABLE IF NOT EXISTS partitions (
    source_name TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    target_path TEXT NOT NULL,
    checksum TEXT NOT NULL,
    rows_loaded INTEGER NOT NULL,
    bytes_written INTEGER NOT NULL,
    source_url TEXT NOT NULL,
    version INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (source_name, partition_key)
);
CREATE TABLE IF NOT EXISTS partition_versions (
    source_name TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    version INTEGER NOT NULL,
    checksum TEXT NOT NULL,
    target_path TEXT NOT NULL,
    rows_loaded INTEGER NOT NULL,
    first_seen_run TEXT NOT NULL REFERENCES runs(run_id),
    created_at TEXT NOT NULL,
    PRIMARY KEY (source_name, partition_key, checksum)
);
"""


def file_checksum(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _safe(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.=-]+", "_", value)


class Journal:
    def __init__(self, path: str | Path, raw_dir: str | Path) -> None:
        self.path = Path(path)
        self.raw_dir = Path(raw_dir)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.raw_dir.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(self.path)
        self.connection.row_factory = sqlite3.Row
        self.connection.execute("PRAGMA foreign_keys = ON")
        self.connection.executescript(SCHEMA)
        self.connection.commit()

    def close(self) -> None:
        self.connection.close()

    def start_run(self, config_fingerprint: str, sources: list[str]) -> str:
        run_id = uuid.uuid4().hex
        with self.connection:
            self.connection.execute(
                "UPDATE runs SET status='interrupted', finished_at=? WHERE status='running'",
                (utc_now(),),
            )
            self.connection.execute(
                "INSERT INTO runs(run_id, started_at, status, config_fingerprint, sources_requested) "
                "VALUES (?, ?, 'running', ?, ?)",
                (run_id, utc_now(), config_fingerprint, json.dumps(sources)),
            )
        return run_id

    def finish_run(self, run_id: str) -> str:
        counts = self.connection.execute(
            "SELECT status, COUNT(*) AS count FROM operations WHERE run_id=? GROUP BY status",
            (run_id,),
        ).fetchall()
        values = {row["status"]: row["count"] for row in counts}
        success = int(values.get("success", 0))
        skipped = int(values.get("skipped", 0))
        failed = int(values.get("failed", 0))
        status = "failed" if failed and not (success or skipped) else ("partial" if failed else "success")
        with self.connection:
            self.connection.execute(
                "UPDATE runs SET finished_at=?, status=?, success_count=?, skipped_count=?, failed_count=? "
                "WHERE run_id=?",
                (utc_now(), status, success, skipped, failed, run_id),
            )
        return status

    def save_partition(self, run_id: str, batch: Batch) -> dict[str, Any]:
        checksum = hashlib.sha256(batch.content).hexdigest()
        existing = self.connection.execute(
            "SELECT * FROM partitions WHERE source_name=? AND partition_key=?",
            (batch.source, batch.partition_key),
        ).fetchone()
        filename = f"{_safe(batch.source)}_{_safe(batch.partition_key)}_{checksum[:16]}.{batch.extension}"
        target = self.raw_dir / batch.source / _safe(batch.partition_key) / filename
        version = int(existing["version"]) + 1 if existing and existing["checksum"] != checksum else (
            int(existing["version"]) if existing else 1
        )

        unchanged = bool(
            existing and existing["checksum"] == checksum and target.is_file()
            and file_checksum(target) == checksum
        )
        bytes_written = 0
        rows_loaded = 0
        reason = "content_unchanged"
        if not unchanged:
            self._atomic_write(target, batch.content)
            bytes_written = len(batch.content)
            rows_loaded = batch.rows
            reason = "recovered_missing_or_corrupt_file" if existing and existing["checksum"] == checksum else (
                "new_source_version" if existing else "new_partition"
            )

        details = dict(batch.details)
        details.update({"reason": reason, "source_rows": batch.rows, "version": version})
        with self.connection:
            self.connection.execute(
                "INSERT INTO operations(operation_id, run_id, source_name, partition_key, started_at, "
                "finished_at, status, attempts, rows_loaded, bytes_written, checksum, target_path, "
                "http_status, error_type, error_message, source_url, details) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, ?, ?)",
                (
                    uuid.uuid4().hex, run_id, batch.source, batch.partition_key,
                    batch.started_at, utc_now(), "skipped" if unchanged else "success",
                    batch.attempts, rows_loaded, bytes_written, checksum, str(target),
                    redact_url(batch.source_url), json.dumps(details, ensure_ascii=False, sort_keys=True),
                ),
            )
            if not unchanged:
                self.connection.execute(
                    "INSERT OR IGNORE INTO partition_versions(source_name, partition_key, version, checksum, "
                    "target_path, rows_loaded, first_seen_run, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        batch.source, batch.partition_key, version, checksum, str(target),
                        batch.rows, run_id, utc_now(),
                    ),
                )
                self.connection.execute(
                    "INSERT INTO partitions(source_name, partition_key, target_path, checksum, rows_loaded, "
                    "bytes_written, source_url, version, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(source_name, partition_key) DO UPDATE SET target_path=excluded.target_path, "
                    "checksum=excluded.checksum, rows_loaded=excluded.rows_loaded, "
                    "bytes_written=excluded.bytes_written, source_url=excluded.source_url, "
                    "version=excluded.version, updated_at=excluded.updated_at",
                    (
                        batch.source, batch.partition_key, str(target), checksum, batch.rows,
                        len(batch.content), redact_url(batch.source_url), version, utc_now(),
                    ),
                )
        return {
            "status": "skipped" if unchanged else "success",
            "source": batch.source,
            "partition_key": batch.partition_key,
            "rows": batch.rows,
            "rows_loaded": rows_loaded,
            "bytes_written": bytes_written,
            "checksum": checksum,
            "path": str(target),
            "reason": reason,
            "version": version,
        }

    def record_failure(self, run_id: str, failure: FetchFailure) -> dict[str, Any]:
        with self.connection:
            self.connection.execute(
                "INSERT INTO operations(operation_id, run_id, source_name, partition_key, started_at, "
                "finished_at, status, attempts, rows_loaded, bytes_written, checksum, target_path, "
                "http_status, error_type, error_message, source_url, details) "
                "VALUES (?, ?, ?, ?, ?, ?, 'failed', ?, 0, 0, NULL, NULL, ?, ?, ?, ?, '{}')",
                (
                    uuid.uuid4().hex, run_id, failure.source, failure.partition_key,
                    failure.started_at, failure.finished_at, failure.attempts, failure.status_code,
                    failure.error_type, failure.error_message, redact_url(failure.source_url),
                ),
            )
        return {
            "status": "failed", "source": failure.source,
            "partition_key": failure.partition_key, "error_type": failure.error_type,
            "error_message": failure.error_message,
        }

    def recent_runs(self, limit: int = 10) -> list[sqlite3.Row]:
        return self.connection.execute(
            "SELECT * FROM runs ORDER BY started_at DESC LIMIT ?", (limit,)
        ).fetchall()

    def recent_operations(self, limit: int = 50) -> list[sqlite3.Row]:
        return self.connection.execute(
            "SELECT * FROM operations ORDER BY started_at DESC, source_name, partition_key LIMIT ?",
            (limit,),
        ).fetchall()

    def watermarks(self) -> list[sqlite3.Row]:
        return self.connection.execute(
            "SELECT source_name, COUNT(*) AS partitions, SUM(rows_loaded) AS rows, "
            "MIN(partition_key) AS first_key, MAX(partition_key) AS last_key, "
            "SUM(bytes_written) AS bytes FROM partitions GROUP BY source_name ORDER BY source_name"
        ).fetchall()

    @staticmethod
    def _atomic_write(target: Path, content: bytes) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        partial = target.with_name(target.name + f".partial-{uuid.uuid4().hex}")
        try:
            with partial.open("wb") as handle:
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(partial, target)
        finally:
            if partial.exists():
                partial.unlink()
