from __future__ import annotations

import csv
import io
import json
from collections import OrderedDict
from typing import Any
from urllib.parse import urlencode

from .http_client import HttpClient, HttpError
from .models import Batch, FetchFailure, SourceResult, utc_now


REDFIN_REQUIRED = [
    "LAST UPDATED", "FREQUENCY", "PERIOD BEGIN", "PERIOD END", "REGION ID",
    "REGION TYPE", "REGION NAME", "METRO", "NEW LISTINGS", "ACTIVE LISTINGS",
    "INVENTORY", "MEDIAN NEW LISTING PRICE PER SQ.FT. ($)",
]


def _data_error(message: str, url: str, attempts: int = 1) -> HttpError:
    return HttpError("invalid_payload", message, attempts=attempts, url=url)


def _csv_line(line: str) -> list[str]:
    try:
        return next(csv.reader([line]))
    except csv.Error as exc:
        raise ValueError(f"Некорректная CSV-строка: {exc}") from exc


def _parse_redfin_content(
    content: bytes,
    *,
    start_date: str,
    end_date: str | None,
    metro: str,
) -> tuple[OrderedDict[str, dict[str, Any]], bool, int, str | None]:
    try:
        text = content.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise ValueError("Redfin: ответ не является UTF-8 CSV") from exc
    lines = text.splitlines(keepends=True)
    if not lines:
        raise ValueError("Redfin: пустой ответ")
    if lines and not lines[-1].endswith(("\n", "\r")):
        lines = lines[:-1]
    if len(lines) < 2:
        raise ValueError("Redfin: диапазон не содержит ни одной полной строки")

    header_line = lines[0]
    headers = _csv_line(header_line)
    missing = [name for name in REDFIN_REQUIRED if name not in headers]
    if missing:
        raise ValueError(f"Redfin: отсутствуют обязательные поля: {missing}")
    index = {name: headers.index(name) for name in REDFIN_REQUIRED}

    groups: OrderedDict[str, dict[str, Any]] = OrderedDict()
    stop = False
    scanned = 0
    latest_period: str | None = None
    for line in lines[1:]:
        values = _csv_line(line)
        if len(values) != len(headers):
            raise ValueError(
                f"Redfin: строка содержит {len(values)} полей вместо {len(headers)}"
            )
        period_begin = values[index["PERIOD BEGIN"]].strip()
        period_end = values[index["PERIOD END"]].strip()
        if latest_period is None:
            latest_period = period_begin
        scanned += 1
        if period_begin < start_date:
            stop = True
            break
        if end_date and period_end > end_date:
            continue
        if values[index["REGION TYPE"]].strip() != "Neighborhood":
            continue
        if values[index["METRO"]].strip() != metro:
            continue
        frequency = values[index["FREQUENCY"]].strip()
        if frequency != "Rolling 3 Months":
            raise ValueError(f"Redfin: неожиданная частота {frequency!r}")
        if period_begin not in groups:
            groups[period_begin] = {
                "lines": [],
                "period_end": period_end,
                "last_updated": values[index["LAST UPDATED"]].strip(),
                "frequency": frequency,
            }
        groups[period_begin]["lines"].append(line)
    return groups, stop, scanned, header_line


def load_redfin(config: dict[str, Any], http: HttpClient) -> SourceResult:
    started = utc_now()
    url = config["url"]
    chunk = int(config.get("range_start_bytes", 8 * 1024 * 1024))
    max_chunk = int(config.get("range_max_bytes", 128 * 1024 * 1024))
    attempts = 0
    bytes_scanned = 0
    response_url = url
    last_modified = None
    try:
        while True:
            result = http.get(
                url,
                headers={"Range": f"bytes=0-{chunk - 1}"},
                max_bytes=min(chunk + 1024, int(http.max_response_bytes)),
            )
            attempts += result.attempts
            response_url = result.url
            last_modified = result.headers.get("Last-Modified") or result.headers.get("last-modified")
            bytes_scanned = len(result.content)
            try:
                groups, stop, scanned, header = _parse_redfin_content(
                    result.content,
                    start_date=config["start_date"],
                    end_date=config.get("end_date"),
                    metro=config["metro"],
                )
            except ValueError as exc:
                raise _data_error(str(exc), response_url, attempts) from exc
            content_range = result.headers.get("Content-Range") or result.headers.get("content-range", "")
            complete_file = result.status_code == 200 or (
                "/" in content_range and content_range.rsplit("/", 1)[-1].isdigit()
                and len(result.content) >= int(content_range.rsplit("/", 1)[-1])
            )
            if stop or complete_file:
                break
            if chunk >= max_chunk:
                raise _data_error(
                    f"Redfin: для периода с {config['start_date']} недостаточно "
                    f"диапазона {max_chunk} байт; увеличьте range_max_bytes",
                    response_url,
                    attempts,
                )
            chunk = min(chunk * 2, max_chunk)

        if not groups:
            raise _data_error(
                "Redfin: в заданном периоде не найдено строк выбранной агломерации",
                response_url,
                attempts,
            )
        finished = utc_now()
        batches = []
        for period_begin, group in groups.items():
            raw_lines = [header, *group["lines"]]
            content = "".join(raw_lines).encode("utf-8")
            batches.append(Batch(
                source="redfin",
                partition_key=f"period_begin={period_begin}",
                content=content,
                rows=len(group["lines"]),
                source_url=response_url,
                extension="csv",
                attempts=attempts,
                started_at=started,
                finished_at=finished,
                details={
                    "period_begin": period_begin,
                    "period_end": group["period_end"],
                    "frequency": group["frequency"],
                    "metro": config["metro"],
                    "last_updated": group["last_updated"],
                    "source_last_modified": last_modified,
                    "range_rows_scanned": scanned,
                    "range_bytes_scanned": bytes_scanned,
                    "raw_grain": "Отобранные исходные строки CSV, все поля источника сохранены",
                },
            ))
        return SourceResult(batches=batches)
    except HttpError as exc:
        return SourceResult(failures=[FetchFailure(
            source="redfin", partition_key="fetch", source_url=exc.url,
            error_type=exc.error_type, error_message=str(exc), attempts=exc.attempts,
            started_at=started, finished_at=utc_now(), status_code=exc.status_code,
        )])


def load_fred(config: dict[str, Any], http: HttpClient) -> SourceResult:
    started = utc_now()
    url = config["url"]
    try:
        result = http.get(url, params={"id": config["series"]}, max_bytes=8 * 1024 * 1024)
        try:
            text = result.content.decode("utf-8-sig")
        except UnicodeDecodeError as exc:
            raise _data_error("FRED: ответ не является UTF-8 CSV", result.url, result.attempts) from exc
        lines = text.splitlines(keepends=True)
        if len(lines) < 2:
            raise _data_error("FRED: CSV не содержит наблюдений", result.url, result.attempts)
        expected = f"observation_date,{config['series']}"
        if lines[0].strip().replace('"', "") != expected:
            raise _data_error(
                f"FRED: неожиданный заголовок {lines[0].strip()!r}", result.url, result.attempts
            )
        groups: OrderedDict[str, list[str]] = OrderedDict()
        for line in lines[1:]:
            values = _csv_line(line)
            if len(values) != 2:
                raise _data_error("FRED: некорректное число полей", result.url, result.attempts)
            observation_date = values[0].strip()
            try:
                from datetime import date
                date.fromisoformat(observation_date)
            except ValueError as exc:
                raise _data_error(
                    f"FRED: некорректная дата {observation_date!r}", result.url, result.attempts
                ) from exc
            if observation_date < config["start_date"]:
                continue
            if config.get("end_date") and observation_date > config["end_date"]:
                continue
            groups.setdefault(observation_date[:7], []).append(line)
        if not groups:
            raise _data_error("FRED: нет наблюдений в заданном периоде", result.url, result.attempts)
        finished = utc_now()
        batches = [Batch(
            source="fred",
            partition_key=f"month={month}",
            content=(lines[0] + "".join(month_lines)).encode("utf-8"),
            rows=len(month_lines),
            source_url=result.url,
            extension="csv",
            attempts=result.attempts,
            started_at=started,
            finished_at=finished,
            details={"series": config["series"], "month": month},
        ) for month, month_lines in groups.items()]
        return SourceResult(batches=batches)
    except HttpError as exc:
        return SourceResult(failures=[FetchFailure(
            source="fred", partition_key="fetch", source_url=exc.url,
            error_type=exc.error_type, error_message=str(exc), attempts=exc.attempts,
            started_at=started, finished_at=utc_now(), status_code=exc.status_code,
        )])


def load_world_bank(config: dict[str, Any], http: HttpClient) -> SourceResult:
    result = SourceResult()
    base = config["url"].rstrip("/")
    for year in range(int(config["start_year"]), int(config["end_year"]) + 1):
        started = utc_now()
        url = f"{base}/country/{config['country']}/indicator/{config['indicator']}"
        params = {"format": "json", "date": f"{year}:{year}", "per_page": 100}
        public_url = f"{url}?{urlencode(params)}"
        try:
            response = http.get(url, params=params, max_bytes=2 * 1024 * 1024)
            try:
                payload = json.loads(response.content)
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                raise _data_error("World Bank: ответ не является JSON", response.url, response.attempts) from exc
            if not isinstance(payload, list) or len(payload) != 2 or not isinstance(payload[1], list):
                raise _data_error("World Bank: неожиданная структура JSON", response.url, response.attempts)
            observations = payload[1]
            if not observations:
                raise _data_error(f"World Bank: нет наблюдений за {year}", response.url, response.attempts)
            for item in observations:
                if str(item.get("date")) != str(year) or item.get("countryiso3code") != config["country"]:
                    raise _data_error("World Bank: наблюдение не соответствует запросу", response.url, response.attempts)
            result.batches.append(Batch(
                source="world_bank",
                partition_key=f"year={year}",
                content=response.content,
                rows=len(observations),
                source_url=response.url,
                extension="json",
                attempts=response.attempts,
                started_at=started,
                finished_at=utc_now(),
                details={
                    "country": config["country"], "indicator": config["indicator"],
                    "year": year, "source_last_updated": payload[0].get("lastupdated"),
                },
            ))
        except HttpError as exc:
            result.failures.append(FetchFailure(
                source="world_bank", partition_key=f"year={year}", source_url=public_url,
                error_type=exc.error_type, error_message=str(exc), attempts=exc.attempts,
                started_at=started, finished_at=utc_now(), status_code=exc.status_code,
            ))
    return result


def load_census(config: dict[str, Any], http: HttpClient) -> SourceResult:
    started = utc_now()
    year = int(config["year"])
    url = config["url"].rstrip("/") + f"/{year}/acs/acs5"
    params = {
        "get": ",".join(["NAME", *config["variables"]]),
        "for": f"county:{','.join(config['counties'])}",
        "in": f"state:{config['state']}",
        "key": config["api_key"],
    }
    public_url = f"{url}?{urlencode({k: v for k, v in params.items() if k != 'key'})}"
    try:
        response = http.get(url, params=params, max_bytes=2 * 1024 * 1024)
        try:
            payload = json.loads(response.content)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise _data_error("Census: ответ не является JSON", response.url, response.attempts) from exc
        if not isinstance(payload, list) or len(payload) < 2 or not all(isinstance(x, list) for x in payload):
            raise _data_error("Census: неожиданная структура JSON", response.url, response.attempts)
        if "NAME" not in payload[0]:
            raise _data_error("Census: в ответе отсутствует NAME", response.url, response.attempts)
        return SourceResult(batches=[Batch(
            source="census", partition_key=f"acs5_year={year}", content=response.content,
            rows=len(payload) - 1, source_url=public_url, extension="json",
            attempts=response.attempts, started_at=started, finished_at=utc_now(),
            details={"year": year, "variables": config["variables"], "counties": config["counties"]},
        )])
    except HttpError as exc:
        return SourceResult(failures=[FetchFailure(
            source="census", partition_key=f"acs5_year={year}", source_url=public_url,
            error_type=exc.error_type, error_message=str(exc), attempts=exc.attempts,
            started_at=started, finished_at=utc_now(), status_code=exc.status_code,
        )])
