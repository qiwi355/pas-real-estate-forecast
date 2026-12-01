from __future__ import annotations

import json
import os
import sqlite3
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml

from .config import ConfigError
from .ingest import IngestLock
from .io_utils import (
    atomic_write_csv,
    checksums_for,
    clean_text,
    decimal_text,
    file_checksum,
    integer_text,
    is_missing,
    normalized_name,
    read_csv_rows,
    remove_partial_files,
    stable_hash,
)
from .mart import build_mart
from .models import utc_now
from .schema_registry import SchemaError, SchemaRegistry, load_contracts


PROCESS_SQL = """
CREATE TABLE IF NOT EXISTS process_runs (
    run_id TEXT PRIMARY KEY,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    status TEXT NOT NULL,
    message TEXT NOT NULL DEFAULT '',
    redfin_partitions INTEGER NOT NULL DEFAULT 0,
    world_bank_partitions INTEGER NOT NULL DEFAULT 0,
    bronze_rows INTEGER NOT NULL DEFAULT 0,
    silver_rows INTEGER NOT NULL DEFAULT 0,
    rejected_rows INTEGER NOT NULL DEFAULT 0,
    gold_rows INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS layer_state (
    layer TEXT NOT NULL,
    object_name TEXT NOT NULL,
    input_hash TEXT NOT NULL,
    output_files_json TEXT NOT NULL,
    rows INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY(layer, object_name)
);
"""


REDFIN_BRONZE_HEADERS = [
    "last_updated", "frequency", "period_begin", "period_end", "region_id", "region_type",
    "region_name", "metro", "new_listings", "active_listings", "inventory",
    "median_new_listing_price_sqft_usd", "source_file", "source_checksum", "partition_key", "source_version",
]

MARKET_HEADERS = [
    "region_key", "region_id", "region_name", "region_name_normalized", "region_type", "metro",
    "period_key", "period_begin", "period_end", "frequency", "rolling_months",
    "median_new_listing_price_sqft_usd", "median_new_listing_price_sqm_usd", "new_listings",
    "active_listings", "inventory", "row_hash", "source_file", "source_checksum", "partition_key",
    "source_version",
]
REJECT_HEADERS = [*MARKET_HEADERS, "reject_reason", "reject_detail"]

WB_BRONZE_HEADERS = [
    "country_code", "country_name", "indicator_code", "indicator_name", "year",
    "inflation_annual_percent", "source_last_updated", "source_file", "source_checksum",
    "partition_key", "source_version",
]
MACRO_HEADERS = [
    "macro_year", "country_code", "country_name", "indicator_code", "indicator_name",
    "inflation_annual_percent", "row_hash", "source_file", "source_checksum", "partition_key", "source_version",
]
MACRO_REJECT_HEADERS = [*MACRO_HEADERS, "reject_reason", "reject_detail"]


class ProcessingError(RuntimeError):
    pass


class ProcessingStore:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(self.path)
        self.connection.row_factory = sqlite3.Row
        self.connection.executescript(PROCESS_SQL)
        self.connection.commit()
        self.schema = SchemaRegistry(self.connection)

    def close(self) -> None:
        self.connection.close()

    def start_run(self, redfin_count: int, world_bank_count: int) -> str:
        import uuid

        run_id = uuid.uuid4().hex
        with self.connection:
            self.connection.execute(
                "UPDATE process_runs SET status='interrupted', finished_at=?, "
                "message='Процесс завершился без фиксации результата' WHERE status='running'",
                (utc_now(),),
            )
            self.connection.execute(
                "INSERT INTO process_runs(run_id, started_at, status, redfin_partitions, world_bank_partitions) "
                "VALUES(?,?,'running',?,?)",
                (run_id, utc_now(), redfin_count, world_bank_count),
            )
        return run_id

    def finish_run(self, run_id: str, status: str, message: str = "", **counts: int) -> None:
        allowed = {key: int(counts.get(key, 0)) for key in (
            "bronze_rows", "silver_rows", "rejected_rows", "gold_rows",
        )}
        with self.connection:
            self.connection.execute(
                "UPDATE process_runs SET finished_at=?, status=?, message=?, bronze_rows=?, "
                "silver_rows=?, rejected_rows=?, gold_rows=? WHERE run_id=?",
                (utc_now(), status, message, allowed["bronze_rows"], allowed["silver_rows"],
                 allowed["rejected_rows"], allowed["gold_rows"], run_id),
            )

    def state_matches(self, layer: str, object_name: str, input_hash: str, paths: list[Path]) -> bool:
        row = self.connection.execute(
            "SELECT * FROM layer_state WHERE layer=? AND object_name=?", (layer, object_name)
        ).fetchone()
        if not row or row["input_hash"] != input_hash:
            return False
        try:
            recorded = json.loads(row["output_files_json"])
            current = checksums_for(paths)
        except (OSError, json.JSONDecodeError):
            return False
        return recorded == current

    def save_state(
        self, layer: str, object_name: str, input_hash: str, paths: list[Path], rows: int,
    ) -> None:
        with self.connection:
            self.connection.execute(
                "INSERT INTO layer_state(layer, object_name, input_hash, output_files_json, rows, updated_at) "
                "VALUES(?,?,?,?,?,?) ON CONFLICT(layer, object_name) DO UPDATE SET "
                "input_hash=excluded.input_hash, output_files_json=excluded.output_files_json, "
                "rows=excluded.rows, updated_at=excluded.updated_at",
                (layer, object_name, input_hash, json.dumps(checksums_for(paths), sort_keys=True), rows, utc_now()),
            )


def _paths(settings: dict[str, Any]) -> dict[str, Path]:
    configured = settings["paths"]
    required = ["raw_dir", "journal", "bronze_dir", "silver_dir", "gold_dir", "processing_journal", "process_lock"]
    missing = [key for key in required if not configured.get(key)]
    if missing:
        raise ConfigError("В paths отсутствуют параметры: " + ", ".join(missing))
    return {key: Path(configured[key]) for key in required}


def _load_raw_partitions(settings: dict[str, Any], source: str) -> list[dict[str, Any]]:
    paths = _paths(settings)
    journal_path = paths["journal"]
    if not journal_path.is_file():
        raise ConfigError("Журнал загрузок не найден. Сначала выполните python -m pas ingest")
    connection = sqlite3.connect(journal_path)
    connection.row_factory = sqlite3.Row
    try:
        records = connection.execute(
            "SELECT * FROM partitions WHERE source_name=? ORDER BY partition_key", (source,)
        ).fetchall()
    finally:
        connection.close()
    result = []
    for record in records:
        path = Path(record["target_path"])
        if not path.is_file():
            raise ProcessingError(f"Файл актуальной партии не найден: {path}")
        checksum = file_checksum(path)
        if checksum != record["checksum"]:
            raise ProcessingError(f"Контрольная сумма сырого файла не совпадает с журналом: {path}")
        result.append({
            "source": source,
            "partition_key": record["partition_key"],
            "path": path,
            "checksum": checksum,
            "version": int(record["version"]),
        })
    return result


def _flatten_world_bank(path: Path) -> tuple[list[str], list[dict[str, Any]], list[dict[str, Any]], str]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ProcessingError(f"World Bank: некорректный JSON в {path}") from exc
    if not isinstance(payload, list) or len(payload) != 2 or not isinstance(payload[1], list):
        raise ProcessingError(f"World Bank: неожиданная структура JSON в {path}")
    metadata = payload[0] if isinstance(payload[0], dict) else {}
    flattened = []
    for observation in payload[1]:
        if not isinstance(observation, dict):
            raise ProcessingError(f"World Bank: наблюдение не является объектом в {path}")
        row: dict[str, Any] = {}
        for key, value in observation.items():
            if isinstance(value, dict):
                for nested_key, nested_value in value.items():
                    row[f"{key}.{nested_key}"] = nested_value
            else:
                row[key] = value
        row["source.lastupdated"] = metadata.get("lastupdated")
        flattened.append(row)
    headers = list(dict.fromkeys(key for row in flattened for key in row))
    return headers, flattened, payload[1], clean_text(metadata.get("lastupdated"))


def _number_or_original(value: Any) -> str:
    if is_missing(value):
        return ""
    try:
        return decimal_text(value)
    except ValueError:
        return clean_text(value)


def _redfin_bronze_rows(part: dict[str, Any], rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    mapping = {
        "LAST UPDATED": "last_updated", "FREQUENCY": "frequency", "PERIOD BEGIN": "period_begin",
        "PERIOD END": "period_end", "REGION ID": "region_id", "REGION TYPE": "region_type",
        "REGION NAME": "region_name", "METRO": "metro",
    }
    numeric = {
        "NEW LISTINGS": "new_listings", "ACTIVE LISTINGS": "active_listings", "INVENTORY": "inventory",
        "MEDIAN NEW LISTING PRICE PER SQ.FT. ($)": "median_new_listing_price_sqft_usd",
    }
    result = []
    for raw in rows:
        row = {target: clean_text(raw.get(source)) for source, target in mapping.items()}
        row.update({target: _number_or_original(raw.get(source)) for source, target in numeric.items()})
        row.update({
            "source_file": str(part["path"]), "source_checksum": part["checksum"],
            "partition_key": part["partition_key"], "source_version": part["version"],
        })
        result.append(row)
    return result


def _world_bank_bronze_rows(
    part: dict[str, Any], observations: list[dict[str, Any]], last_updated: str,
) -> list[dict[str, Any]]:
    result = []
    for raw in observations:
        indicator = raw.get("indicator") if isinstance(raw.get("indicator"), dict) else {}
        country = raw.get("country") if isinstance(raw.get("country"), dict) else {}
        result.append({
            "country_code": clean_text(raw.get("countryiso3code")),
            "country_name": clean_text(country.get("value")),
            "indicator_code": clean_text(indicator.get("id")),
            "indicator_name": clean_text(indicator.get("value")),
            "year": clean_text(raw.get("date")),
            "inflation_annual_percent": _number_or_original(raw.get("value")),
            "source_last_updated": last_updated,
            "source_file": str(part["path"]), "source_checksum": part["checksum"],
            "partition_key": part["partition_key"], "source_version": part["version"],
        })
    return result


def _reject_market(row: dict[str, Any], reason: str, detail: str) -> dict[str, Any]:
    rejected = {header: row.get(header, "") for header in MARKET_HEADERS}
    rejected.update({"reject_reason": reason, "reject_detail": detail})
    return rejected


def _normalize_market(
    bronze: dict[str, Any], dictionaries: dict[str, Any], conversion_factor: str,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    row = {header: bronze.get(header, "") for header in MARKET_HEADERS}
    region_id = clean_text(bronze.get("region_id"))
    if not region_id:
        return None, _reject_market(row, "missing_region_id", "Пустой REGION ID")
    aliases = dictionaries.get("region_id_aliases") or {}
    region_id = clean_text(aliases.get(region_id, region_id))
    region_name = clean_text(bronze.get("region_name"))
    if not region_name:
        return None, _reject_market(row, "missing_region_name", "Пустое REGION NAME")
    name_key = normalized_name(region_name)
    region_name = clean_text((dictionaries.get("region_name_aliases") or {}).get(name_key, region_name))
    name_key = normalized_name(region_name)

    region_type = clean_text(bronze.get("region_type"))
    allowed_types = set(dictionaries.get("allowed_region_types") or ["Neighborhood"])
    if region_type not in allowed_types:
        return None, _reject_market(row, "unexpected_region_type", region_type)
    frequency = clean_text(bronze.get("frequency"))
    rolling_months = (dictionaries.get("frequency_rolling_months") or {}).get(frequency)
    if not rolling_months:
        return None, _reject_market(row, "unexpected_frequency", frequency)

    period_begin = clean_text(bronze.get("period_begin"))
    period_end = clean_text(bronze.get("period_end"))
    try:
        begin_date = date.fromisoformat(period_begin)
        end_date = date.fromisoformat(period_end)
    except ValueError:
        return None, _reject_market(row, "invalid_period", f"{period_begin} — {period_end}")
    if end_date < begin_date:
        return None, _reject_market(row, "invalid_period", "PERIOD END раньше PERIOD BEGIN")
    expected_partition = f"period_begin={period_begin}"
    if clean_text(bronze.get("partition_key")) != expected_partition:
        return None, _reject_market(row, "outside_partition", bronze.get("partition_key", ""))

    numeric_fields = [
        "median_new_listing_price_sqft_usd", "new_listings", "active_listings", "inventory",
    ]
    for field in numeric_fields:
        value = bronze.get(field)
        if is_missing(value):
            row[field] = ""
            continue
        try:
            row[field] = decimal_text(value)
        except ValueError as exc:
            return None, _reject_market(row, "invalid_number", f"{field}: {exc}")
        if Decimal(row[field]) < 0:
            return None, _reject_market(row, "negative_value", field)

    if row["median_new_listing_price_sqft_usd"]:
        row["median_new_listing_price_sqm_usd"] = decimal_text(
            Decimal(row["median_new_listing_price_sqft_usd"]) * Decimal(str(conversion_factor))
        )
    else:
        row["median_new_listing_price_sqm_usd"] = ""

    row.update({
        "region_key": f"redfin:{region_id}", "region_id": region_id,
        "region_name": region_name, "region_name_normalized": name_key,
        "region_type": region_type, "metro": clean_text(bronze.get("metro")),
        "period_key": period_begin, "period_begin": period_begin, "period_end": period_end,
        "frequency": frequency, "rolling_months": int(rolling_months),
    })
    row["row_hash"] = stable_hash({key: row.get(key, "") for key in MARKET_HEADERS if key != "row_hash"})
    return row, None


def _build_silver_market(
    bronze_paths: list[Path], dictionaries: dict[str, Any], conversion_factor: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    accepted_candidates: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    bronze_count = 0
    for path in bronze_paths:
        _, bronze_rows = read_csv_rows(path)
        bronze_count += len(bronze_rows)
        for bronze in bronze_rows:
            row, reject = _normalize_market(bronze, dictionaries, conversion_factor)
            if reject:
                rejected.append(reject)
            elif row:
                accepted_candidates.append(row)

    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in accepted_candidates:
        groups[(row["region_key"], row["period_key"])].append(row)

    accepted: list[dict[str, Any]] = []
    signature_fields = [
        "region_name_normalized", "region_type", "metro", "period_end", "frequency", "rolling_months",
        "median_new_listing_price_sqft_usd", "median_new_listing_price_sqm_usd", "new_listings",
        "active_listings", "inventory",
    ]
    for key in sorted(groups):
        group = groups[key]
        signatures = {stable_hash({field: row.get(field, "") for field in signature_fields}) for row in group}
        if len(signatures) > 1:
            for row in group:
                rejected.append(_reject_market(
                    row, "conflicting_observation",
                    "Один район и период содержат разные значения; автоматический выбор запрещён",
                ))
            continue
        accepted.append(group[0])
        for duplicate in group[1:]:
            rejected.append(_reject_market(duplicate, "duplicate_exact", "Сохранена первая идентичная строка"))

    accepted.sort(key=lambda row: (row["period_begin"], row["region_id"]))
    rejected.sort(key=lambda row: (row.get("period_begin", ""), row.get("region_id", ""), row["reject_reason"]))
    if len(accepted) + len(rejected) != bronze_count:
        raise ProcessingError("Silver Redfin: нарушен баланс входных, принятых и отклонённых строк")
    return accepted, rejected


def _reject_macro(row: dict[str, Any], reason: str, detail: str) -> dict[str, Any]:
    rejected = {header: row.get(header, "") for header in MACRO_HEADERS}
    rejected.update({"reject_reason": reason, "reject_detail": detail})
    return rejected


def _build_silver_macro(bronze_paths: list[Path]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    candidates = []
    rejected = []
    bronze_count = 0
    for path in bronze_paths:
        _, rows = read_csv_rows(path)
        bronze_count += len(rows)
        for bronze in rows:
            row = {header: bronze.get(header, "") for header in MACRO_HEADERS}
            row["macro_year"] = bronze.get("year", "")
            if not clean_text(row["country_code"]) or not clean_text(row["indicator_code"]):
                rejected.append(_reject_macro(row, "missing_key", "Страна или показатель не заполнены"))
                continue
            try:
                row["macro_year"] = integer_text(row["macro_year"])
                year = int(row["macro_year"])
                if year < 1900 or year > 2100:
                    raise ValueError("год вне диапазона")
                row["inflation_annual_percent"] = decimal_text(row["inflation_annual_percent"])
            except ValueError as exc:
                rejected.append(_reject_macro(row, "invalid_value", str(exc)))
                continue
            row["row_hash"] = stable_hash({key: row.get(key, "") for key in MACRO_HEADERS if key != "row_hash"})
            candidates.append(row)

    groups: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in candidates:
        groups[(row["country_code"], row["indicator_code"], row["macro_year"])].append(row)
    accepted = []
    for key in sorted(groups):
        group = groups[key]
        values = {row["inflation_annual_percent"] for row in group}
        if len(values) > 1:
            rejected.extend(_reject_macro(row, "conflicting_observation", "Разные значения одного года") for row in group)
        else:
            accepted.append(group[0])
            rejected.extend(_reject_macro(row, "duplicate_exact", "Сохранена первая строка") for row in group[1:])
    accepted.sort(key=lambda row: (row["macro_year"], row["country_code"], row["indicator_code"]))
    if len(accepted) + len(rejected) != bronze_count:
        raise ProcessingError("Silver World Bank: нарушен баланс строк")
    return accepted, rejected


def _gold_paths(gold_dir: Path) -> list[Path]:
    names = [
        "dim_neighborhood", "dim_neighborhood_alias", "dim_period", "dim_macro_year",
        "fact_neighborhood_period",
    ]
    return [*(gold_dir / f"{name}.csv" for name in names),
            gold_dir / "mart_neighborhood_period.csv", gold_dir / "pas_mart.sqlite"]


def _build_gold_inputs(
    market_rows: list[dict[str, Any]], macro_rows: list[dict[str, Any]], conversion_factor: str,
) -> dict[str, list[dict[str, Any]]]:
    periods: dict[str, dict[str, Any]] = {}
    for row in market_rows:
        key = row["period_key"]
        candidate = {
            "period_key": key,
            "period_begin": row["period_begin"],
            "period_end": row["period_end"],
            "frequency": row["frequency"],
            "rolling_months": int(row["rolling_months"]),
            "period_year": date.fromisoformat(row["period_begin"]).year,
            "period_quarter": (date.fromisoformat(row["period_begin"]).month - 1) // 3 + 1,
        }
        if key in periods and periods[key] != candidate:
            raise ProcessingError(f"Период {key} имеет несовместимые границы или частоту")
        periods[key] = candidate

    neighborhoods: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in market_rows:
        neighborhoods[row["region_key"]].append(row)
    dim_neighborhood = []
    dim_aliases = []
    for region_key in sorted(neighborhoods):
        rows = neighborhoods[region_key]
        latest = max(rows, key=lambda row: (row["period_begin"], row["region_name"]))
        dim_neighborhood.append({
            "region_key": region_key, "region_id": latest["region_id"],
            "region_name": latest["region_name"], "region_name_normalized": latest["region_name_normalized"],
            "region_type": latest["region_type"], "metro": latest["metro"],
            "first_period_begin": min(row["period_begin"] for row in rows),
            "last_period_begin": max(row["period_begin"] for row in rows),
        })
        aliases: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in rows:
            aliases[row["region_name_normalized"]].append(row)
        for name_key in sorted(aliases):
            group = aliases[name_key]
            dim_aliases.append({
                "region_key": region_key, "source_region_name": group[-1]["region_name"],
                "region_name_normalized": name_key,
                "first_period_begin": min(row["period_begin"] for row in group),
                "last_period_begin": max(row["period_begin"] for row in group),
            })

    fact = []
    seen_keys = set()
    seen_hashes = set()
    for row in market_rows:
        key = (row["region_key"], row["period_key"])
        if key in seen_keys or row["row_hash"] in seen_hashes:
            raise ProcessingError(f"Gold: повтор ключа или строки {key}")
        seen_keys.add(key)
        seen_hashes.add(row["row_hash"])
        sqft = row["median_new_listing_price_sqft_usd"]
        sqm = row["median_new_listing_price_sqm_usd"]
        if sqft:
            expected = decimal_text(Decimal(sqft) * Decimal(str(conversion_factor)))
            if Decimal(expected) != Decimal(sqm):
                raise ProcessingError(f"Gold: ошибка пересчёта цены для {key}")
        fact.append({
            "region_key": row["region_key"], "period_key": row["period_key"],
            "median_new_listing_price_sqft_usd": sqft,
            "median_new_listing_price_sqm_usd": sqm,
            "new_listings": row["new_listings"], "active_listings": row["active_listings"],
            "inventory": row["inventory"], "has_target": 1 if sqm else 0,
            "row_hash": row["row_hash"], "source_file": row["source_file"],
            "source_checksum": row["source_checksum"], "source_version": int(row["source_version"]),
        })

    dim_macro = [{
        "macro_year": int(row["macro_year"]), "country_code": row["country_code"],
        "indicator_code": row["indicator_code"],
        "inflation_annual_percent": row["inflation_annual_percent"],
        "source_checksum": row["source_checksum"],
    } for row in macro_rows]
    return {
        "dim_neighborhood": dim_neighborhood,
        "dim_neighborhood_alias": dim_aliases,
        "dim_period": [periods[key] for key in sorted(periods)],
        "dim_macro_year": sorted(dim_macro, key=lambda row: (row["macro_year"], row["country_code"])),
        "fact_neighborhood_period": sorted(fact, key=lambda row: (row["period_key"], row["region_key"])),
    }


def _event(layer: str, object_name: str, status: str, rows: int, path: Path) -> dict[str, Any]:
    return {"layer": layer, "object": object_name, "status": status, "rows": rows, "path": str(path)}


def run_processing(settings: dict[str, Any], *, force: bool = False) -> dict[str, Any]:
    paths = _paths(settings)
    processing = settings.get("processing") or {}
    contracts_path = Path(processing.get("schema_contracts", "config/schema_contracts.yaml"))
    dictionaries_path = Path(processing.get("dictionaries", "config/dictionaries.yaml"))
    transform_version = int(processing.get("transform_version", 1))
    conversion_factor = str(processing.get("sqft_to_sqm", "10.7639104"))
    try:
        Decimal(conversion_factor)
    except Exception as exc:
        raise ConfigError("processing.sqft_to_sqm должен быть числом") from exc

    redfin_parts = _load_raw_partitions(settings, "redfin")
    world_bank_parts = _load_raw_partitions(settings, "world_bank")
    if not redfin_parts:
        raise ConfigError("В реестре нет актуальных партий Redfin. Сначала выполните python -m pas ingest")

    prepared_redfin = []
    for part in redfin_parts:
        headers, rows = read_csv_rows(part["path"])
        prepared_redfin.append({**part, "headers": headers, "rows": rows})
    prepared_world_bank = []
    for part in world_bank_parts:
        headers, rows, observations, last_updated = _flatten_world_bank(part["path"])
        prepared_world_bank.append({
            **part, "headers": headers, "rows": rows, "observations": observations, "last_updated": last_updated,
        })

    store = ProcessingStore(paths["processing_journal"])
    events: list[dict[str, Any]] = []
    run_id = ""
    try:
        with IngestLock(paths["process_lock"]):
            for directory in (paths["bronze_dir"], paths["silver_dir"], paths["gold_dir"]):
                remove_partial_files(directory)
            run_id = store.start_run(len(redfin_parts), len(world_bank_parts))
            try:
                contracts = load_contracts(contracts_path)
                dictionaries = yaml.safe_load(dictionaries_path.read_text(encoding="utf-8")) or {}
                for part in prepared_redfin:
                    part["schema"] = store.schema.validate(
                        run_id, "redfin", part["headers"], part["rows"], contracts["redfin"],
                    )
                for part in prepared_world_bank:
                    part["schema"] = store.schema.validate(
                        run_id, "world_bank", part["headers"], part["rows"], contracts["world_bank"],
                    )

                redfin_bronze_paths = []
                bronze_redfin_rows = 0
                for part in prepared_redfin:
                    output = paths["bronze_dir"] / "redfin" / f"{part['partition_key']}.csv"
                    rows = _redfin_bronze_rows(part, part["rows"])
                    input_hash = stable_hash({
                        "raw": part["checksum"], "schema": part["schema"]["signature_hash"], "bronze_version": 1,
                    })
                    status = "written"
                    if not force and store.state_matches("bronze", part["partition_key"], input_hash, [output]):
                        status = "skipped"
                    else:
                        atomic_write_csv(output, REDFIN_BRONZE_HEADERS, rows)
                        store.save_state("bronze", part["partition_key"], input_hash, [output], len(rows))
                    redfin_bronze_paths.append(output)
                    bronze_redfin_rows += len(rows)
                    events.append(_event("bronze", f"redfin/{part['partition_key']}", status, len(rows), output))

                world_bank_bronze_paths = []
                bronze_world_bank_rows = 0
                for part in prepared_world_bank:
                    output = paths["bronze_dir"] / "world_bank" / f"{part['partition_key']}.csv"
                    rows = _world_bank_bronze_rows(part, part["observations"], part["last_updated"])
                    input_hash = stable_hash({
                        "raw": part["checksum"], "schema": part["schema"]["signature_hash"], "bronze_version": 1,
                    })
                    status = "written"
                    if not force and store.state_matches("bronze", part["partition_key"], input_hash, [output]):
                        status = "skipped"
                    else:
                        atomic_write_csv(output, WB_BRONZE_HEADERS, rows)
                        store.save_state("bronze", part["partition_key"], input_hash, [output], len(rows))
                    world_bank_bronze_paths.append(output)
                    bronze_world_bank_rows += len(rows)
                    events.append(_event("bronze", f"world_bank/{part['partition_key']}", status, len(rows), output))

                market_path = paths["silver_dir"] / "redfin" / "market_observations.csv"
                market_rejects_path = paths["silver_dir"] / "redfin" / "market_rejects.csv"
                market_outputs = [market_path, market_rejects_path]
                market_input_hash = stable_hash({
                    "bronze": checksums_for(redfin_bronze_paths), "transform_version": transform_version,
                    "dictionaries": file_checksum(dictionaries_path), "conversion_factor": conversion_factor,
                })
                if not force and store.state_matches("silver", "redfin_market", market_input_hash, market_outputs):
                    _, market_rows = read_csv_rows(market_path)
                    _, market_rejects = read_csv_rows(market_rejects_path)
                    market_status = "skipped"
                else:
                    market_rows, market_rejects = _build_silver_market(
                        redfin_bronze_paths, dictionaries, conversion_factor,
                    )
                    atomic_write_csv(market_path, MARKET_HEADERS, market_rows)
                    atomic_write_csv(market_rejects_path, REJECT_HEADERS, market_rejects)
                    store.save_state("silver", "redfin_market", market_input_hash, market_outputs, len(market_rows))
                    market_status = "written"
                events.append(_event("silver", "redfin_market", market_status, len(market_rows), market_path))
                events.append(_event("silver", "redfin_rejects", market_status, len(market_rejects), market_rejects_path))

                macro_path = paths["silver_dir"] / "world_bank" / "macro_observations.csv"
                macro_rejects_path = paths["silver_dir"] / "world_bank" / "macro_rejects.csv"
                macro_outputs = [macro_path, macro_rejects_path]
                macro_input_hash = stable_hash({
                    "bronze": checksums_for(world_bank_bronze_paths), "transform_version": transform_version,
                })
                if not force and store.state_matches("silver", "world_bank_macro", macro_input_hash, macro_outputs):
                    _, macro_rows = read_csv_rows(macro_path)
                    _, macro_rejects = read_csv_rows(macro_rejects_path)
                    macro_status = "skipped"
                else:
                    macro_rows, macro_rejects = _build_silver_macro(world_bank_bronze_paths)
                    atomic_write_csv(macro_path, MACRO_HEADERS, macro_rows)
                    atomic_write_csv(macro_rejects_path, MACRO_REJECT_HEADERS, macro_rejects)
                    store.save_state("silver", "world_bank_macro", macro_input_hash, macro_outputs, len(macro_rows))
                    macro_status = "written"
                events.append(_event("silver", "world_bank_macro", macro_status, len(macro_rows), macro_path))
                events.append(_event("silver", "world_bank_rejects", macro_status, len(macro_rejects), macro_rejects_path))

                gold_outputs = _gold_paths(paths["gold_dir"])
                gold_input_hash = stable_hash({
                    "silver": checksums_for([*market_outputs, *macro_outputs]),
                    "transform_version": transform_version, "conversion_factor": conversion_factor,
                })
                if not force and store.state_matches("gold", "neighborhood_period", gold_input_hash, gold_outputs):
                    gold_status = "skipped"
                else:
                    inputs = _build_gold_inputs(market_rows, macro_rows, conversion_factor)
                    if len(inputs["fact_neighborhood_period"]) != len(market_rows):
                        raise ProcessingError("Gold: число строк факта не совпадает с silver")
                    build_mart(paths["gold_dir"], inputs)
                    store.save_state("gold", "neighborhood_period", gold_input_hash, gold_outputs, len(market_rows))
                    gold_status = "written"
                events.append(_event(
                    "gold", "neighborhood_period", gold_status, len(market_rows), paths["gold_dir"] / "pas_mart.sqlite",
                ))

                store.finish_run(
                    run_id, "success", bronze_rows=bronze_redfin_rows + bronze_world_bank_rows,
                    silver_rows=len(market_rows) + len(macro_rows),
                    rejected_rows=len(market_rejects) + len(macro_rejects), gold_rows=len(market_rows),
                )
            except Exception as exc:
                store.finish_run(run_id, "failed", f"{type(exc).__name__}: {exc}")
                raise
        return {
            "run_id": run_id, "status": "success", "events": events,
            "bronze_rows": bronze_redfin_rows + bronze_world_bank_rows,
            "silver_rows": len(market_rows) + len(macro_rows),
            "rejected_rows": len(market_rejects) + len(macro_rejects), "gold_rows": len(market_rows),
            "target_rows": sum(row.get("median_new_listing_price_sqm_usd", "") != "" for row in market_rows),
            "duplicate_rows": sum(row.get("reject_reason") == "duplicate_exact" for row in market_rejects),
            "database": str(paths["gold_dir"] / "pas_mart.sqlite"),
        }
    finally:
        store.close()
