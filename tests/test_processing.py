from __future__ import annotations

import csv
import io
import json
import sqlite3
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path

from pas.config import load_settings
from pas.io_utils import checksums_for, read_csv_rows
from pas.journal import Journal
from pas.models import Batch, utc_now
from pas.processing import run_processing
from pas.schema_registry import SchemaError


REDFIN_HEADERS = [
    "LAST UPDATED", "FREQUENCY", "PERIOD BEGIN", "PERIOD END", "REGION ID", "REGION TYPE",
    "REGION NAME", "METRO", "NEW LISTINGS", "ACTIVE LISTINGS", "INVENTORY",
    "MEDIAN NEW LISTING PRICE PER SQ.FT. ($)",
]


def redfin_row(
    region_id="1", name="Same Name", begin="2020-01-01", end="2020-03-31",
    price="500", new="10", active="20", inventory="2",
):
    return {
        "LAST UPDATED": "2020-04-15", "FREQUENCY": "Rolling 3 Months", "PERIOD BEGIN": begin,
        "PERIOD END": end, "REGION ID": region_id, "REGION TYPE": "Neighborhood", "REGION NAME": name,
        "METRO": "New York, NY metro area", "NEW LISTINGS": new, "ACTIVE LISTINGS": active,
        "INVENTORY": inventory, "MEDIAN NEW LISTING PRICE PER SQ.FT. ($)": price,
    }


def csv_content(rows, headers=None, extra=None):
    headers = list(headers or REDFIN_HEADERS)
    if extra:
        headers.append(extra)
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=headers, extrasaction="ignore", lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow(row)
    return output.getvalue().encode("utf-8")


def world_bank_content(year=2020, value=1.5):
    return json.dumps([
        {"page": 1, "lastupdated": "2021-12-01"},
        [{
            "indicator": {"id": "FP.CPI.TOTL.ZG", "value": "Inflation, consumer prices (annual %)"},
            "country": {"id": "US", "value": "United States"}, "countryiso3code": "USA",
            "date": str(year), "value": value, "unit": "", "obs_status": "", "decimal": 1,
        }],
    ]).encode("utf-8")


class ProcessingTestCase(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.settings = deepcopy(load_settings("config/settings.yaml"))
        self.settings["paths"].update({
            "raw_dir": str(self.root / "raw"), "journal": str(self.root / "load_journal.sqlite"),
            "lock": str(self.root / "ingest.lock"), "bronze_dir": str(self.root / "bronze"),
            "silver_dir": str(self.root / "silver"), "gold_dir": str(self.root / "gold"),
            "processing_journal": str(self.root / "processing.sqlite"),
            "process_lock": str(self.root / "process.lock"),
        })
        self.settings["processing"]["schema_contracts"] = str(Path("config/schema_contracts.yaml").resolve())
        self.settings["processing"]["dictionaries"] = str(Path("config/dictionaries.yaml").resolve())

    def tearDown(self):
        self.temporary.cleanup()

    def save(self, source, key, content, rows, extension):
        journal = Journal(self.settings["paths"]["journal"], self.settings["paths"]["raw_dir"])
        try:
            run = journal.start_run("test", [source])
            event = journal.save_partition(run, Batch(
                source=source, partition_key=key, content=content, rows=rows,
                source_url="https://example.test/data", extension=extension, attempts=1,
                started_at=utc_now(), finished_at=utc_now(),
            ))
            journal.finish_run(run)
            return event
        finally:
            journal.close()

    def add_redfin(self, rows, begin="2020-01-01", headers=None, extra=None):
        return self.save(
            "redfin", f"period_begin={begin}", csv_content(rows, headers=headers, extra=extra), len(rows), "csv",
        )

    def add_world_bank(self, year=2020, value=1.5):
        return self.save("world_bank", f"year={year}", world_bank_content(year, value), 1, "json")

    def silver_rows(self):
        return read_csv_rows(self.root / "silver/redfin/market_observations.csv")[1]

    def silver_rejects(self):
        return read_csv_rows(self.root / "silver/redfin/market_rejects.csv")[1]

    def test_end_to_end_conversion_entity_resolution_and_macro_join(self):
        first = redfin_row()
        self.add_redfin([
            first,
            redfin_row(region_id="2", name="Same Name", price="250"),
            dict(first),
        ])
        self.add_redfin([
            redfin_row(begin="2020-02-01", end="2020-04-30", price="NA"),
        ], begin="2020-02-01")
        self.add_world_bank(2020, 1.5)
        result = run_processing(self.settings)
        self.assertEqual(result["silver_rows"], 4)  # 3 Redfin + 1 World Bank
        self.assertEqual(result["gold_rows"], 3)
        self.assertEqual(result["target_rows"], 2)
        self.assertEqual(result["duplicate_rows"], 1)
        rows = self.silver_rows()
        self.assertEqual(len({row["region_key"] for row in rows if row["period_begin"] == "2020-01-01"}), 2)
        price = next(row for row in rows if row["region_id"] == "1" and row["period_begin"] == "2020-01-01")
        self.assertEqual(float(price["median_new_listing_price_sqm_usd"]), 5381.9552)
        missing = next(row for row in rows if row["period_begin"] == "2020-02-01")
        self.assertEqual(missing["median_new_listing_price_sqm_usd"], "")
        connection = sqlite3.connect(self.root / "gold/pas_mart.sqlite")
        try:
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM dim_neighborhood").fetchone()[0], 2)
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM vw_neighborhood_period_price").fetchone()[0], 3)
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM vw_neighborhood_period_price WHERE inflation_annual_percent=1.5").fetchone()[0], 3)
            self.assertEqual(connection.execute("PRAGMA foreign_key_check").fetchall(), [])
        finally:
            connection.close()

    def test_repeat_is_idempotent_and_force_rebuilds(self):
        self.add_redfin([redfin_row()])
        first = run_processing(self.settings)
        self.assertTrue(all(event["status"] == "written" for event in first["events"]))
        outputs = list((self.root / "bronze").rglob("*.csv")) + list((self.root / "silver").rglob("*.csv"))
        outputs += list((self.root / "gold").glob("*.csv")) + [self.root / "gold/pas_mart.sqlite"]
        before = checksums_for(outputs)
        second = run_processing(self.settings)
        self.assertTrue(all(event["status"] == "skipped" for event in second["events"]))
        self.assertEqual(checksums_for(outputs), before)
        forced = run_processing(self.settings, force=True)
        self.assertTrue(all(event["status"] == "written" for event in forced["events"]))

    def test_invalid_values_and_conflicts_are_rejected(self):
        conflict_a = redfin_row(region_id="2", name="Conflict", price="500")
        conflict_b = redfin_row(region_id="2", name="Conflict", price="501")
        self.add_redfin([
            redfin_row(), redfin_row(region_id="3", price="-1"),
            redfin_row(region_id="4", price="broken"), conflict_a, conflict_b,
        ])
        result = run_processing(self.settings)
        self.assertEqual(result["gold_rows"], 1)
        reasons = [row["reject_reason"] for row in self.silver_rejects()]
        self.assertEqual(reasons.count("negative_value"), 1)
        self.assertEqual(reasons.count("invalid_number"), 1)
        self.assertEqual(reasons.count("conflicting_observation"), 2)

    def test_missing_required_column_stops_before_bronze(self):
        headers = [header for header in REDFIN_HEADERS if header != "REGION ID"]
        self.add_redfin([redfin_row()], headers=headers)
        with self.assertRaises(SchemaError):
            run_processing(self.settings)
        self.assertFalse((self.root / "bronze/redfin").exists())
        connection = sqlite3.connect(self.root / "processing.sqlite")
        try:
            status = connection.execute("SELECT status FROM process_runs").fetchone()[0]
            event = connection.execute("SELECT event_type, status FROM schema_history").fetchone()
        finally:
            connection.close()
        self.assertEqual(status, "failed")
        self.assertEqual(tuple(event), ("incompatible_change", "rejected"))

    def test_new_period_rebuilds_only_new_bronze_and_derived_layers(self):
        self.add_redfin([redfin_row()])
        run_processing(self.settings)
        self.add_redfin([
            redfin_row(begin="2020-02-01", end="2020-04-30"),
        ], begin="2020-02-01")
        result = run_processing(self.settings)
        statuses = {(event["layer"], event["object"]): event["status"] for event in result["events"]}
        self.assertEqual(statuses[("bronze", "redfin/period_begin=2020-01-01")], "skipped")
        self.assertEqual(statuses[("bronze", "redfin/period_begin=2020-02-01")], "written")
        self.assertEqual(statuses[("silver", "redfin_market")], "written")
        self.assertEqual(statuses[("gold", "neighborhood_period")], "written")
        self.assertEqual(result["gold_rows"], 2)

    def test_compatible_extra_column_increments_schema_version(self):
        self.add_redfin([redfin_row()])
        run_processing(self.settings)
        self.add_redfin([redfin_row()], extra="FUTURE FIELD")
        run_processing(self.settings)
        connection = sqlite3.connect(self.root / "processing.sqlite")
        try:
            version = connection.execute(
                "SELECT version FROM schema_current WHERE object_name='redfin'"
            ).fetchone()[0]
            events = connection.execute(
                "SELECT event_type FROM schema_history WHERE object_name='redfin' ORDER BY event_id"
            ).fetchall()
        finally:
            connection.close()
        self.assertEqual(version, 2)
        self.assertIn(("column_added",), events)

    def test_missing_gold_output_is_rebuilt_without_rebuilding_bronze(self):
        self.add_redfin([redfin_row()])
        run_processing(self.settings)
        (self.root / "gold/mart_neighborhood_period.csv").unlink()
        result = run_processing(self.settings)
        statuses = {(event["layer"], event["object"]): event["status"] for event in result["events"]}
        self.assertEqual(statuses[("bronze", "redfin/period_begin=2020-01-01")], "skipped")
        self.assertEqual(statuses[("silver", "redfin_market")], "skipped")
        self.assertEqual(statuses[("gold", "neighborhood_period")], "written")
        self.assertTrue((self.root / "gold/mart_neighborhood_period.csv").is_file())

    def test_transform_version_rebuilds_silver_and_gold_not_bronze(self):
        self.add_redfin([redfin_row()])
        run_processing(self.settings)
        self.settings["processing"]["transform_version"] = 2
        result = run_processing(self.settings)
        self.assertTrue(all(
            event["status"] == "skipped" for event in result["events"] if event["layer"] == "bronze"
        ))
        self.assertTrue(all(
            event["status"] == "written" for event in result["events"] if event["layer"] in {"silver", "gold"}
        ))

    def test_macro_is_not_backfilled_from_another_year(self):
        self.add_redfin([redfin_row(begin="2021-01-01", end="2021-03-31")], begin="2021-01-01")
        self.add_world_bank(2020, 1.5)
        run_processing(self.settings)
        connection = sqlite3.connect(self.root / "gold/pas_mart.sqlite")
        try:
            row = connection.execute(
                "SELECT macro_year, inflation_annual_percent, macro_available FROM vw_neighborhood_period_price"
            ).fetchone()
        finally:
            connection.close()
        self.assertEqual(row, (2021, None, 0))


if __name__ == "__main__":
    unittest.main()
