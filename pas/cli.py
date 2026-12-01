from __future__ import annotations

import argparse
import os
import sqlite3
import sys
from pathlib import Path

from .config import ConfigError, load_settings
from .ingest import IngestAlreadyRunning, run_ingest
from .journal import Journal
from .mart import mart_summary
from .processing import ProcessingError, run_processing
from .schema_registry import SchemaError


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


def command_process(args: argparse.Namespace) -> int:
    settings = load_settings(args.config)
    try:
        result = run_processing(settings, force=args.force)
    except (ProcessingError, SchemaError, OSError, sqlite3.Error) as exc:
        print(f"Ошибка обработки: {exc}", file=sys.stderr)
        return 1
    labels = {"written": "записано", "skipped": "без изменений"}
    print(f"Запуск обработки: {result['run_id']}")
    for event in result["events"]:
        print(
            f"[{labels.get(event['status'], event['status'])}] {event['layer']} / {event['object']}: "
            f"{event['rows']} строк"
        )
    print(
        f"Итог: bronze={result['bronze_rows']}; silver={result['silver_rows']}; "
        f"отклонено={result['rejected_rows']}; gold={result['gold_rows']}; "
        f"с целевой ценой={result['target_rows']}; точные повторы={result['duplicate_rows']}"
    )
    print(f"Витрина: {result['database']}")
    return 0


def command_mart(args: argparse.Namespace) -> int:
    settings = load_settings(args.config)
    database = Path(settings["paths"]["gold_dir"]) / "pas_mart.sqlite"
    try:
        summary = mart_summary(database, top=args.top)
    except (FileNotFoundError, sqlite3.Error) as exc:
        raise ConfigError(str(exc)) from exc
    print(f"Витрина: {summary['rows']} строк; районов: {summary['neighborhoods']}; периодов: {summary['periods']}")
    print(f"Диапазон: {summary['first_period']} — {summary['last_period']}")
    print(f"Строк с целевой ценой: {summary['target_rows']}; с макропоказателем: {summary['macro_rows']}")
    average = summary["average_price_sqm"]
    print(f"Средняя цена по непустым ячейкам: {average:.2f} $/м²" if average is not None else "Целевых цен нет")
    if summary["top_latest"]:
        print("Наибольшие цены в последнем периоде:")
        for row in summary["top_latest"]:
            print(f"  {row['region_name']}: {row['median_new_listing_price_sqm_usd']:.2f} $/м²")
    return 0


def command_schema(args: argparse.Namespace) -> int:
    settings = load_settings(args.config)
    database = Path(settings["paths"]["processing_journal"])
    if not database.is_file():
        raise ConfigError("Реестр схемы пуст: сначала выполните python -m pas process")
    connection = sqlite3.connect(database)
    connection.row_factory = sqlite3.Row
    try:
        rows = connection.execute(
            "SELECT * FROM schema_history ORDER BY event_id DESC LIMIT ?", (args.limit,)
        ).fetchall()
    finally:
        connection.close()
    if not rows:
        print("История схемы пуста")
        return 0
    for row in rows:
        print(
            f"{row['created_at']} | {row['object_name']} | версия {row['version']} | "
            f"{row['event_type']} | {row['status']} | {row['details_json']}"
        )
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
    process = sub.add_parser("process", help="Построить слои bronze, silver и аналитическую витрину gold")
    process.add_argument("--force", action="store_true", help="Пересобрать объекты даже при неизменных входах")
    process.set_defaults(handler=command_process)
    mart = sub.add_parser("mart", help="Показать объём и основные показатели витрины")
    mart.add_argument("--top", type=int, default=5, help="Число районов в кратком рейтинге")
    mart.set_defaults(handler=command_mart)
    schema = sub.add_parser("schema", help="Показать историю контрактов и версий схемы")
    schema.add_argument("--limit", type=int, default=50)
    schema.set_defaults(handler=command_schema)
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
