from __future__ import annotations

import os
from copy import deepcopy
from datetime import date
from pathlib import Path
from typing import Any

import yaml


class ConfigError(ValueError):
    """Ошибка конфигурации, которую нужно исправить до запуска загрузки."""


def _bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    value = str(value).strip().lower()
    if value in {"1", "true", "yes", "on"}:
        return True
    if value in {"0", "false", "no", "off"}:
        return False
    raise ConfigError(f"Ожидалось логическое значение, получено: {value!r}")


def _set_if_env(settings: dict[str, Any], env_name: str, path: tuple[str, ...], cast=lambda x: x) -> None:
    value = os.getenv(env_name)
    if value is None or value == "":
        return
    target = settings
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = cast(value)


def _optional_date(value: Any) -> str | None:
    if value in (None, "", "null"):
        return None
    try:
        return date.fromisoformat(str(value)).isoformat()
    except ValueError as exc:
        raise ConfigError(f"Дата должна иметь формат YYYY-MM-DD: {value!r}") from exc


def _year(value: Any) -> int:
    try:
        year = int(value)
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"Год должен быть целым числом: {value!r}") from exc
    if year < 1900 or year > 2100:
        raise ConfigError(f"Недопустимый год: {year}")
    return year


def load_settings(path: str | Path = "config/settings.yaml") -> dict[str, Any]:
    config_path = Path(path)
    if not config_path.is_file():
        raise ConfigError(f"Файл конфигурации не найден: {config_path}")
    try:
        loaded = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise ConfigError(f"Некорректный YAML в {config_path}: {exc}") from exc
    if not isinstance(loaded, dict):
        raise ConfigError("Корень конфигурации должен быть объектом YAML")
    settings = deepcopy(loaded)

    _set_if_env(settings, "PAS_REDFIN_START_DATE", ("sources", "redfin", "start_date"))
    _set_if_env(settings, "PAS_REDFIN_END_DATE", ("sources", "redfin", "end_date"))
    _set_if_env(settings, "PAS_REDFIN_METRO", ("sources", "redfin", "metro"))
    _set_if_env(settings, "PAS_FRED_START_DATE", ("sources", "fred", "start_date"))
    _set_if_env(settings, "PAS_FRED_END_DATE", ("sources", "fred", "end_date"))
    _set_if_env(settings, "PAS_WORLDBANK_START_YEAR", ("sources", "world_bank", "start_year"), _year)
    _set_if_env(settings, "PAS_WORLDBANK_END_YEAR", ("sources", "world_bank", "end_year"), _year)
    _set_if_env(settings, "PAS_CENSUS_ENABLED", ("sources", "census", "enabled"), _bool)
    _set_if_env(settings, "PAS_CENSUS_YEAR", ("sources", "census", "year"), _year)
    _set_if_env(settings, "CENSUS_API_KEY", ("sources", "census", "api_key"))
    _set_if_env(settings, "PAS_RAW_DIR", ("paths", "raw_dir"))
    _set_if_env(settings, "PAS_JOURNAL", ("paths", "journal"))
    _set_if_env(settings, "PAS_LOCK", ("paths", "lock"))
    _set_if_env(settings, "PAS_BRONZE_DIR", ("paths", "bronze_dir"))
    _set_if_env(settings, "PAS_SILVER_DIR", ("paths", "silver_dir"))
    _set_if_env(settings, "PAS_GOLD_DIR", ("paths", "gold_dir"))
    _set_if_env(settings, "PAS_PROCESSING_JOURNAL", ("paths", "processing_journal"))
    _set_if_env(settings, "PAS_PROCESS_LOCK", ("paths", "process_lock"))

    for section in ("http", "paths", "sources"):
        if section not in settings:
            raise ConfigError(f"В конфигурации отсутствует раздел {section}")
    for name in ("redfin", "fred", "world_bank", "census"):
        if name not in settings["sources"]:
            raise ConfigError(f"В конфигурации отсутствует источник {name}")

    redfin = settings["sources"]["redfin"]
    redfin["start_date"] = _optional_date(redfin.get("start_date"))
    redfin["end_date"] = _optional_date(redfin.get("end_date"))
    if not redfin["start_date"]:
        raise ConfigError("Для Redfin необходимо задать start_date")
    if redfin["end_date"] and redfin["end_date"] < redfin["start_date"]:
        raise ConfigError("Redfin: end_date раньше start_date")

    fred = settings["sources"]["fred"]
    fred["start_date"] = _optional_date(fred.get("start_date"))
    fred["end_date"] = _optional_date(fred.get("end_date"))
    if not fred["start_date"]:
        raise ConfigError("Для FRED необходимо задать start_date")
    if fred["end_date"] and fred["end_date"] < fred["start_date"]:
        raise ConfigError("FRED: end_date раньше start_date")

    world_bank = settings["sources"]["world_bank"]
    world_bank["start_year"] = _year(world_bank.get("start_year"))
    world_bank["end_year"] = _year(world_bank.get("end_year") or date.today().year)
    if world_bank["end_year"] < world_bank["start_year"]:
        raise ConfigError("World Bank: end_year раньше start_year")

    census = settings["sources"]["census"]
    census["enabled"] = _bool(census.get("enabled", False))
    census["year"] = _year(census.get("year"))
    census["api_key"] = census.get("api_key") or None
    if census["enabled"] and not census["api_key"]:
        raise ConfigError(
            "Census включён, но ключ не задан. Получите бесплатный ключ "
            "https://api.census.gov/data/key_signup.html и задайте CENSUS_API_KEY"
        )

    for key in ("timeout_connect", "timeout_read", "retries", "backoff_seconds", "max_response_bytes"):
        if key not in settings["http"]:
            raise ConfigError(f"В разделе http отсутствует параметр {key}")
    if int(settings["http"]["retries"]) < 1:
        raise ConfigError("http.retries должен быть не меньше 1")
    return settings
