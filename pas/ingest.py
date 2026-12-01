from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Any, Callable

from .config import ConfigError
from .http_client import HttpClient
from .journal import Journal
from .models import Batch, FetchFailure, SourceResult, utc_now
from .sources import load_census, load_fred, load_redfin, load_world_bank


Loader = Callable[[dict[str, Any], HttpClient], SourceResult]
LOADERS: dict[str, Loader] = {
    "redfin": load_redfin,
    "fred": load_fred,
    "world_bank": load_world_bank,
    "census": load_census,
}


class IngestAlreadyRunning(RuntimeError):
    pass


class IngestLock:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.acquired = False

    def __enter__(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.exists():
            try:
                pid = int(self.path.read_text(encoding="utf-8").strip())
                os.kill(pid, 0)
            except (ValueError, ProcessLookupError):
                self.path.unlink(missing_ok=True)
            except PermissionError:
                pass
            else:
                raise IngestAlreadyRunning(f"Загрузка уже выполняется, PID {pid}")
            if self.path.exists():
                raise IngestAlreadyRunning(f"Обнаружен активный файл блокировки: {self.path}")
        try:
            descriptor = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError as exc:
            raise IngestAlreadyRunning(f"Загрузка уже выполняется: {self.path}") from exc
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(str(os.getpid()))
        self.acquired = True
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        if self.acquired:
            self.path.unlink(missing_ok=True)


def config_fingerprint(settings: dict[str, Any]) -> str:
    safe = json.loads(json.dumps(settings))
    if safe.get("sources", {}).get("census", {}).get("api_key"):
        safe["sources"]["census"]["api_key"] = "***"
    encoded = json.dumps(safe, ensure_ascii=False, sort_keys=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _unexpected_failure(source: str, exc: Exception) -> FetchFailure:
    return FetchFailure(
        source=source, partition_key="fetch", source_url="",
        error_type="unexpected", error_message=f"{type(exc).__name__}: {exc}",
        attempts=0, started_at=utc_now(), finished_at=utc_now(),
    )


def run_ingest(
    settings: dict[str, Any],
    *,
    only: set[str] | None = None,
    loaders: dict[str, Loader] | None = None,
) -> dict[str, Any]:
    available = loaders or LOADERS
    enabled = [name for name, config in settings["sources"].items() if config.get("enabled")]
    if only:
        unknown = only - set(available)
        if unknown:
            raise ConfigError(f"Неизвестные источники: {', '.join(sorted(unknown))}")
        enabled = [name for name in enabled if name in only]
    if not enabled:
        raise ConfigError("Не выбрано ни одного включённого источника")

    journal = Journal(settings["paths"]["journal"], settings["paths"]["raw_dir"])
    events: list[dict[str, Any]] = []
    run_id = None
    try:
        with IngestLock(settings["paths"]["lock"]):
            for partial in Path(settings["paths"]["raw_dir"]).rglob("*.partial-*"):
                partial.unlink(missing_ok=True)
            run_id = journal.start_run(config_fingerprint(settings), enabled)
            http = HttpClient(settings["http"])
            for name in enabled:
                try:
                    result = available[name](settings["sources"][name], http)
                except Exception as exc:  # изоляция неожиданного сбоя одного источника
                    result = SourceResult(failures=[_unexpected_failure(name, exc)])
                for failure in result.failures:
                    events.append(journal.record_failure(run_id, failure))
                for batch in result.batches:
                    try:
                        events.append(journal.save_partition(run_id, batch))
                    except Exception as exc:
                        failure = FetchFailure(
                            source=batch.source, partition_key=batch.partition_key,
                            source_url=batch.source_url, error_type="write_error",
                            error_message=f"{type(exc).__name__}: {exc}", attempts=batch.attempts,
                            started_at=batch.started_at, finished_at=utc_now(),
                        )
                        events.append(journal.record_failure(run_id, failure))
            status = journal.finish_run(run_id)
    finally:
        journal.close()
    return {"run_id": run_id, "status": status, "events": events, "sources": enabled}
