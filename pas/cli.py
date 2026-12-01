from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from .config import ConfigError, load_settings
from .ingest import IngestAlreadyRunning, run_ingest
from .journal import Journal


STATUS_RU = {"success": "записано", "skipped": "без изменений", "failed": "ошибка"}


def _bytes(value: int) -> str:
    if value >= 1024 * 1024:
        return f"{value / 1024 / 1024:.2f} МиБ"
    if value >= 1024:
        return f"{value / 1024:.1f} КиБ"
    return f"{value} Б"


def command_ingest(args: argparse.Namespace) -> int:
    settings = load_settings(args.config)
    only = set(args.only.split(",")) if args.only else None
    result = run_ingest(settings, only=only)
    print(f"Запуск: {result['run_id']}")
    print(f"Источники: {', '.join(result['sources'])}")
    for event in result["events"]:
        prefix = f"[{STATUS_RU.get(event['status'], event['status'])}] {event['source']} / {event['partition_key']}"
        if event["status"] == "failed":
            print(f"{prefix}: {event['error_type']} — {event['error_message']}")
        elif event["status"] == "skipped":
            print(f"{prefix}: {event['rows']} строк источника, запись не потребовалась")
        else:
            print(
                f"{prefix}: {event['rows_loaded']} строк, {_bytes(event['bytes_written'])}, "
                f"версия {event['version']}, {event['reason']}"
            )
    failed = sum(event["status"] == "failed" for event in result["events"])
    skipped = sum(event["status"] == "skipped" for event in result["events"])
    success = sum(event["status"] == "success" for event in result["events"])
    rows = sum(event.get("rows_loaded", 0) for event in result["events"])
    bytes_written = sum(event.get("bytes_written", 0) for event in result["events"])
    print(
        f"Итог: {result['status']}; записано партий: {success}; без изменений: {skipped}; "
        f"ошибок: {failed}; новых строк: {rows}; записано: {_bytes(bytes_written)}"
    )
    print(f"Журнал: {settings['paths']['journal']}")
    return 1 if failed else 0


def _journal(args: argparse.Namespace) -> Journal:
    settings = load_settings(args.config)
    return Journal(settings["paths"]["journal"], settings["paths"]["raw_dir"])


def command_journal(args: argparse.Namespace) -> int:
    journal = _journal(args)
    try:
        print("ПОСЛЕДНИЕ ЗАПУСКИ")
        for row in journal.recent_runs(args.limit):
            print(
                f"{row['started_at']} | {row['run_id'][:12]} | {row['status']} | "
                f"success={row['success_count']} skipped={row['skipped_count']} failed={row['failed_count']}"
            )
        print("\nПОСЛЕДНИЕ ОПЕРАЦИИ")
        for row in journal.recent_operations(args.limit * 5):
            print(
                f"{row['started_at']} | {row['run_id'][:12]} | {row['source_name']} | "
                f"{row['partition_key']} | {row['status']} | rows={row['rows_loaded']} | "
                f"bytes={row['bytes_written']} | {row['error_type'] or ''}"
            )
    finally:
        journal.close()
    return 0


def command_watermarks(args: argparse.Namespace) -> int:
    journal = _journal(args)
    try:
        rows = journal.watermarks()
        if not rows:
            print("Реестр пуст: сначала выполните python -m pas ingest")
            return 0
        for row in rows:
            print(
                f"{row['source_name']}: партий={row['partitions']}, строк={row['rows']}, "
                f"диапазон={row['first_key']} … {row['last_key']}, объём={_bytes(row['bytes'])}"
            )
    finally:
        journal.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m pas", description="Загрузка источников ПАС")
    parser.add_argument("--config", default=os.getenv("PAS_CONFIG", "config/settings.yaml"))
    sub = parser.add_subparsers(dest="command", required=True)
    ingest = sub.add_parser("ingest", help="Получить и сохранить новые или изменённые партии")
    ingest.add_argument("--only", help="Список источников через запятую: redfin,fred,world_bank,census")
    ingest.set_defaults(handler=command_ingest)
    journal = sub.add_parser("journal", help="Показать журнал запусков и операций")
    journal.add_argument("--limit", type=int, default=5)
    journal.set_defaults(handler=command_journal)
    watermarks = sub.add_parser("watermarks", help="Показать реестр текущих партий")
    watermarks.set_defaults(handler=command_watermarks)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return int(args.handler(args))
    except ConfigError as exc:
        print(f"Ошибка конфигурации: {exc}", file=sys.stderr)
        return 2
    except IngestAlreadyRunning as exc:
        print(f"Запуск запрещён: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("Запуск прерван пользователем", file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
