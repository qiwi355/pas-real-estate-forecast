from __future__ import annotations

import json
import sqlite3
from datetime import date
from pathlib import Path
from typing import Any

import yaml

from .io_utils import decimal_text, integer_text, is_missing, stable_hash
from .models import utc_now


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS schema_current (
    object_name TEXT PRIMARY KEY,
    version INTEGER NOT NULL,
    signature_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS schema_history (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    object_name TEXT NOT NULL,
    version INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    status TEXT NOT NULL,
    details_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"""


class SchemaError(RuntimeError):
    pass


def load_contracts(path: str | Path) -> dict[str, Any]:
    config_path = Path(path)
    if not config_path.is_file():
        raise SchemaError(f"Файл контрактов схемы не найден: {config_path}")
    loaded = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict) or not isinstance(loaded.get("objects"), dict):
        raise SchemaError("Контракт схемы должен содержать раздел objects")
    return loaded["objects"]


def _valid_values(rows: list[dict[str, Any]], column: str, expected: str) -> tuple[int, int]:
    valid = 0
    invalid = 0
    for row in rows:
        value = row.get(column)
        if is_missing(value):
            continue
        try:
            if expected == "number":
                decimal_text(value)
            elif expected == "integer":
                integer_text(value)
            elif expected == "date":
                date.fromisoformat(str(value).strip())
            else:
                valid += 1
                continue
            valid += 1
        except (ValueError, TypeError):
            invalid += 1
    return valid, invalid


class SchemaRegistry:
    def __init__(self, connection: sqlite3.Connection) -> None:
        self.connection = connection
        self.connection.executescript(SCHEMA_SQL)
        self.connection.commit()

    def validate(
        self,
        run_id: str,
        object_name: str,
        headers: list[str],
        rows: list[dict[str, Any]],
        contract: dict[str, Any],
    ) -> dict[str, Any]:
        required = list(contract.get("required_columns", []))
        types = dict(contract.get("types", {}))
        missing = [column for column in required if column not in headers]
        added = [column for column in headers if column not in required and column not in types]

        signature = {
            "columns": {column: types.get(column, "string") for column in headers},
            "required": sorted(required),
        }
        previous = self.connection.execute(
            "SELECT * FROM schema_current WHERE object_name=?", (object_name,)
        ).fetchone()
        previous_signature = json.loads(previous["signature_json"]) if previous else None
        previous_columns = set(previous_signature["columns"]) if previous_signature else set()
        current_columns = set(headers)
        removed = sorted(previous_columns - current_columns) if previous_signature else []
        introduced = sorted(current_columns - previous_columns) if previous_signature else added

        type_changes: list[dict[str, str]] = []
        value_warnings: list[dict[str, Any]] = []
        for column, expected in types.items():
            if column not in headers:
                continue
            valid, invalid = _valid_values(rows, column, expected)
            nonempty = valid + invalid
            if nonempty and valid == 0 and expected in {"number", "integer", "date"}:
                type_changes.append({"column": column, "expected": expected, "actual": "nonmatching"})
            elif invalid:
                value_warnings.append({"column": column, "invalid_rows": invalid})

        if previous_signature:
            for column in sorted(previous_columns & current_columns):
                before = previous_signature["columns"][column]
                after = signature["columns"][column]
                if before != after:
                    type_changes.append({"column": column, "expected": before, "actual": after})

        version = int(previous["version"]) + 1 if previous and previous_signature != signature else (
            int(previous["version"]) if previous else 1
        )
        if missing or type_changes:
            details = {"missing_required": missing, "type_changes": type_changes}
            self._record(run_id, object_name, version, "incompatible_change", "rejected", details)
            fragments = []
            if missing:
                fragments.append("отсутствуют обязательные поля: " + ", ".join(missing))
            if type_changes:
                fragments.append("изменился тип полей: " + ", ".join(x["column"] for x in type_changes))
            raise SchemaError(f"{object_name}: " + "; ".join(fragments))

        if not previous:
            self._record(run_id, object_name, 1, "baseline", "accepted", {
                "columns": len(headers), "compatible_extra_columns": added,
            })
        elif previous_signature != signature:
            if introduced:
                self._record(run_id, object_name, version, "column_added", "accepted", {"columns": introduced})
            if removed:
                self._record(run_id, object_name, version, "column_removed", "accepted", {"columns": removed})
            if not introduced and not removed:
                self._record(run_id, object_name, version, "contract_changed", "accepted", {})
        for warning in value_warnings:
            self._record(run_id, object_name, version, "invalid_values", "accepted", warning)

        with self.connection:
            self.connection.execute(
                "INSERT INTO schema_current(object_name, version, signature_json, updated_at) VALUES(?,?,?,?) "
                "ON CONFLICT(object_name) DO UPDATE SET version=excluded.version, "
                "signature_json=excluded.signature_json, updated_at=excluded.updated_at",
                (object_name, version, json.dumps(signature, ensure_ascii=False, sort_keys=True), utc_now()),
            )
        return {"version": version, "signature_hash": stable_hash(signature), "value_warnings": value_warnings}

    def _record(
        self, run_id: str, object_name: str, version: int, event_type: str,
        status: str, details: dict[str, Any],
    ) -> None:
        with self.connection:
            self.connection.execute(
                "INSERT INTO schema_history(run_id, object_name, version, event_type, status, details_json, created_at) "
                "VALUES(?,?,?,?,?,?,?)",
                (run_id, object_name, version, event_type, status,
                 json.dumps(details, ensure_ascii=False, sort_keys=True), utc_now()),
            )

    def history(self, limit: int = 50) -> list[sqlite3.Row]:
        return self.connection.execute(
            "SELECT * FROM schema_history ORDER BY event_id DESC LIMIT ?", (limit,)
        ).fetchall()
