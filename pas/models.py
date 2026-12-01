from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@dataclass
class Batch:
    source: str
    partition_key: str
    content: bytes
    rows: int
    source_url: str
    extension: str
    attempts: int
    started_at: str
    finished_at: str
    details: dict[str, Any] = field(default_factory=dict)


@dataclass
class FetchFailure:
    source: str
    partition_key: str
    source_url: str
    error_type: str
    error_message: str
    attempts: int
    started_at: str
    finished_at: str
    status_code: int | None = None


@dataclass
class SourceResult:
    batches: list[Batch] = field(default_factory=list)
    failures: list[FetchFailure] = field(default_factory=list)
