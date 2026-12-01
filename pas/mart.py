from __future__ import annotations

import os
import sqlite3
import uuid
from pathlib import Path
from typing import Any

from .io_utils import atomic_write_csv


MART_SQL = """
CREATE TABLE dim_neighborhood (
    region_key TEXT PRIMARY KEY,
    region_id TEXT NOT NULL UNIQUE,
    region_name TEXT NOT NULL,
    region_name_normalized TEXT NOT NULL,
    region_type TEXT NOT NULL,
    metro TEXT NOT NULL,
    first_period_begin TEXT NOT NULL,
    last_period_begin TEXT NOT NULL
);
CREATE TABLE dim_neighborhood_alias (
    region_key TEXT NOT NULL,
    source_region_name TEXT NOT NULL,
    region_name_normalized TEXT NOT NULL,
    first_period_begin TEXT NOT NULL,
    last_period_begin TEXT NOT NULL,
    PRIMARY KEY(region_key, region_name_normalized)
);
CREATE TABLE dim_period (
    period_key TEXT PRIMARY KEY,
    period_begin TEXT NOT NULL UNIQUE,
    period_end TEXT NOT NULL,
    frequency TEXT NOT NULL,
    rolling_months INTEGER NOT NULL,
    period_year INTEGER NOT NULL,
    period_quarter INTEGER NOT NULL
);
CREATE TABLE dim_macro_year (
    macro_year INTEGER NOT NULL,
    country_code TEXT NOT NULL,
    indicator_code TEXT NOT NULL,
    inflation_annual_percent REAL,
    source_checksum TEXT NOT NULL,
    PRIMARY KEY(macro_year, country_code, indicator_code)
);
CREATE TABLE fact_neighborhood_period (
    region_key TEXT NOT NULL,
    period_key TEXT NOT NULL,
    median_new_listing_price_sqft_usd REAL,
    median_new_listing_price_sqm_usd REAL,
    new_listings REAL,
    active_listings REAL,
    inventory REAL,
    has_target INTEGER NOT NULL,
    row_hash TEXT NOT NULL UNIQUE,
    source_file TEXT NOT NULL,
    source_checksum TEXT NOT NULL,
    source_version INTEGER NOT NULL,
    PRIMARY KEY(region_key, period_key),
    FOREIGN KEY(region_key) REFERENCES dim_neighborhood(region_key),
    FOREIGN KEY(period_key) REFERENCES dim_period(period_key)
);
CREATE VIEW vw_neighborhood_period_price AS
SELECT
    f.region_key,
    n.region_id,
    n.region_name,
    n.region_type,
    n.metro,
    f.period_key,
    p.period_begin,
    p.period_end,
    p.frequency,
    p.rolling_months,
    p.period_year,
    p.period_quarter,
    f.median_new_listing_price_sqft_usd,
    f.median_new_listing_price_sqm_usd,
    f.new_listings,
    f.active_listings,
    f.inventory,
    f.has_target,
    p.period_year AS macro_year,
    m.inflation_annual_percent,
    CASE WHEN m.inflation_annual_percent IS NULL THEN 0 ELSE 1 END AS macro_available,
    f.row_hash,
    f.source_file,
    f.source_checksum,
    f.source_version
FROM fact_neighborhood_period f
JOIN dim_neighborhood n ON n.region_key = f.region_key
JOIN dim_period p ON p.period_key = f.period_key
LEFT JOIN dim_macro_year m
    ON m.macro_year = p.period_year
   AND m.country_code = 'USA'
   AND m.indicator_code = 'FP.CPI.TOTL.ZG';
"""


TABLES = {
    "dim_neighborhood": [
        "region_key", "region_id", "region_name", "region_name_normalized", "region_type", "metro",
        "first_period_begin", "last_period_begin",
    ],
    "dim_neighborhood_alias": [
        "region_key", "source_region_name", "region_name_normalized", "first_period_begin", "last_period_begin",
    ],
    "dim_period": [
        "period_key", "period_begin", "period_end", "frequency", "rolling_months", "period_year", "period_quarter",
    ],
    "dim_macro_year": ["macro_year", "country_code", "indicator_code", "inflation_annual_percent", "source_checksum"],
    "fact_neighborhood_period": [
        "region_key", "period_key", "median_new_listing_price_sqft_usd", "median_new_listing_price_sqm_usd",
        "new_listings", "active_listings", "inventory", "has_target", "row_hash", "source_file",
        "source_checksum", "source_version",
    ],
}

MART_HEADERS = [
    "region_key", "region_id", "region_name", "region_type", "metro", "period_key", "period_begin",
    "period_end", "frequency", "rolling_months", "period_year", "period_quarter",
    "median_new_listing_price_sqft_usd", "median_new_listing_price_sqm_usd", "new_listings",
    "active_listings", "inventory", "has_target", "macro_year", "inflation_annual_percent",
    "macro_available", "row_hash", "source_file", "source_checksum", "source_version",
]


def build_mart(gold_dir: str | Path, inputs: dict[str, list[dict[str, Any]]]) -> list[Path]:
    gold = Path(gold_dir)
    gold.mkdir(parents=True, exist_ok=True)
    output_paths: list[Path] = []
    for table, headers in TABLES.items():
        path = gold / f"{table}.csv"
        atomic_write_csv(path, headers, inputs[table])
        output_paths.append(path)

    database = gold / "pas_mart.sqlite"
    temporary = gold / f"pas_mart.partial-{uuid.uuid4().hex}.sqlite"
    try:
        connection = sqlite3.connect(temporary)
        try:
            connection.executescript(MART_SQL)
            for table, headers in TABLES.items():
                placeholders = ",".join("?" for _ in headers)
                sql = f"INSERT INTO {table} ({','.join(headers)}) VALUES ({placeholders})"
                values = []
                for row in inputs[table]:
                    values.append(tuple(None if row.get(header) == "" else row.get(header) for header in headers))
                connection.executemany(sql, values)
            connection.commit()
            rows = connection.execute("SELECT * FROM vw_neighborhood_period_price ORDER BY period_begin, region_id").fetchall()
            mart_path = gold / "mart_neighborhood_period.csv"
            atomic_write_csv(mart_path, MART_HEADERS, [dict(zip(MART_HEADERS, row)) for row in rows])
            output_paths.append(mart_path)
        finally:
            connection.close()
        os.replace(temporary, database)
    finally:
        temporary.unlink(missing_ok=True)
    output_paths.append(database)
    return output_paths


def mart_summary(database_path: str | Path, top: int = 5) -> dict[str, Any]:
    path = Path(database_path)
    if not path.is_file():
        raise FileNotFoundError(f"Витрина не найдена: {path}. Сначала выполните python -m pas process")
    connection = sqlite3.connect(path)
    connection.row_factory = sqlite3.Row
    try:
        summary = dict(connection.execute(
            "SELECT COUNT(*) AS rows, COUNT(DISTINCT region_key) AS neighborhoods, "
            "COUNT(DISTINCT period_key) AS periods, MIN(period_begin) AS first_period, "
            "MAX(period_end) AS last_period, SUM(has_target) AS target_rows, "
            "SUM(macro_available) AS macro_rows, "
            "AVG(median_new_listing_price_sqm_usd) AS average_price_sqm "
            "FROM vw_neighborhood_period_price"
        ).fetchone())
        summary["top_latest"] = [dict(row) for row in connection.execute(
            "WITH latest AS (SELECT MAX(period_begin) AS value FROM vw_neighborhood_period_price) "
            "SELECT region_name, median_new_listing_price_sqm_usd, new_listings "
            "FROM vw_neighborhood_period_price, latest "
            "WHERE period_begin=latest.value AND has_target=1 "
            "ORDER BY median_new_listing_price_sqm_usd DESC LIMIT ?", (top,)
        ).fetchall()]
        return summary
    finally:
        connection.close()
