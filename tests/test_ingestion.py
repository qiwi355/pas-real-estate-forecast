from __future__ import annotations

import csv
import io
import json
import tempfile
import unittest
from pathlib import Path
from urllib.parse import urlencode

import requests

from pas.config import ConfigError, load_settings
from pas.http_client import HttpClient, HttpError
from pas.ingest import run_ingest
from pas.journal import Journal
from pas.models import Batch, FetchFailure, SourceResult, utc_now
from pas.sources import load_fred, load_redfin, load_world_bank


class FakeResponse:
    def __init__(self, content=b"ok", status=200, headers=None, url="https://example.test/data"):
        self.content = content
        self.status_code = status
        self.headers = headers or {}
        self.url = url

    def iter_content(self, chunk_size=1):
        yield self.content

    def close(self):
        pass


class FakeSession:
    def __init__(self, outcomes):
        self.outcomes = list(outcomes)
        self.headers = {}
        self.calls = []

    def request(self, method, url, params=None, **kwargs):
        self.calls.append((method, url, params, kwargs))
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        if params:
            outcome.url = url + ("&" if "?" in url else "?") + urlencode(params)
        else:
            outcome.url = url
        return outcome


def http_for(outcomes):
    return HttpClient({
        "timeout_connect": 0.1, "timeout_read": 0.1, "retries": 3,
        "backoff_seconds": 0, "max_response_bytes": 1024 * 1024,
        "max_retry_after_seconds": 0,
    }, session=FakeSession(outcomes))


def batch(source="fred", key="month=2026-01", content=b"a,b\n1,2\n"):
    return Batch(
        source=source, partition_key=key, content=content, rows=1,
        source_url="https://example.test/data", extension="csv", attempts=1,
        started_at=utc_now(), finished_at=utc_now(),
    )


class HttpTests(unittest.TestCase):
    def test_retries_429_and_uses_second_response(self):
        session = FakeSession([
            FakeResponse(status=429, headers={"Retry-After": "0"}),
            FakeResponse(content=b"success"),
        ])
        client = HttpClient({
            "timeout_connect": 1, "timeout_read": 1, "retries": 2,
            "backoff_seconds": 0, "max_response_bytes": 100,
        }, session=session)
        result = client.get("https://example.test/data")
        self.assertEqual(result.content, b"success")
        self.assertEqual(result.attempts, 2)
        self.assertEqual(len(session.calls), 2)

    def test_does_not_retry_404(self):
        session = FakeSession([FakeResponse(status=404)])
        client = HttpClient({
            "timeout_connect": 1, "timeout_read": 1, "retries": 3,
            "backoff_seconds": 0, "max_response_bytes": 100,
        }, session=session)
        with self.assertRaises(HttpError) as ctx:
            client.get("https://example.test/missing")
        self.assertEqual(ctx.exception.status_code, 404)
        self.assertEqual(len(session.calls), 1)

    def test_rejects_oversized_response(self):
        client = http_for([FakeResponse(content=b"12345")])
        with self.assertRaises(HttpError) as ctx:
            client.get("https://example.test/data", max_bytes=4)
        self.assertEqual(ctx.exception.error_type, "too_large")


class SourceTests(unittest.TestCase):
    def test_fred_filters_and_splits_months(self):
        content = (
            b"observation_date,MORTGAGE30US\n"
            b"2025-12-26,6.50\n2026-01-02,6.60\n"
            b"2026-01-09,6.61\n2026-02-06,6.70\n"
        )
        result = load_fred({
            "url": "https://fred.test/csv", "series": "MORTGAGE30US",
            "start_date": "2026-01-01", "end_date": "2026-01-31",
        }, http_for([FakeResponse(content=content)]))
        self.assertEqual(len(result.failures), 0)
        self.assertEqual(len(result.batches), 1)
        self.assertEqual(result.batches[0].partition_key, "month=2026-01")
        self.assertEqual(result.batches[0].rows, 2)

    def test_redfin_filters_metro_and_rolling_periods(self):
        headers = [
            "LAST UPDATED", "FREQUENCY", "PERIOD BEGIN", "PERIOD END", "REGION ID",
            "REGION TYPE", "REGION NAME", "METRO", "NEW LISTINGS", "ACTIVE LISTINGS",
            "INVENTORY", "MEDIAN NEW LISTING PRICE PER SQ.FT. ($)",
        ]
        rows = [headers]
        for period, end, name, metro in [
            ("2026-08-01", "2026-10-31", "Allerton", "New York, NY metro area"),
            ("2026-08-01", "2026-10-31", "Arlington", "New York, NY metro area"),
            ("2026-08-01", "2026-10-31", "Other", "Chicago, IL metro area"),
            ("2026-07-01", "2026-09-30", "Allerton", "New York, NY metro area"),
            ("2026-05-01", "2026-07-31", "Allerton", "New York, NY metro area"),
        ]:
            rows.append(["2026-11-03", "Rolling 3 Months", period, end, "1", "Neighborhood", name, metro, "10", "20", "5", "500"])
        output = io.StringIO()
        writer = csv.writer(output, lineterminator="\n")
        writer.writerows(rows)
        content = output.getvalue().encode()
        response = FakeResponse(
            content=content, status=206,
            headers={"Content-Range": f"bytes 0-{len(content)-1}/999999"},
        )
        result = load_redfin({
            "url": "https://redfin.test/data.csv", "metro": "New York, NY metro area",
            "start_date": "2026-06-01", "end_date": None,
            "range_start_bytes": len(content), "range_max_bytes": len(content),
        }, http_for([response]))
        self.assertEqual(len(result.failures), 0)
        self.assertEqual([b.partition_key for b in result.batches], ["period_begin=2026-08-01", "period_begin=2026-07-01"])
        self.assertEqual([b.rows for b in result.batches], [2, 1])
        self.assertIn(b"Rolling 3 Months", result.batches[0].content)

    def test_redfin_excludes_period_whose_end_exceeds_limit(self):
        headers = [
            "LAST UPDATED", "FREQUENCY", "PERIOD BEGIN", "PERIOD END", "REGION ID",
            "REGION TYPE", "REGION NAME", "METRO", "NEW LISTINGS", "ACTIVE LISTINGS",
            "INVENTORY", "MEDIAN NEW LISTING PRICE PER SQ.FT. ($)",
        ]
        rows = [headers]
        for period, end in [
            ("2026-08-01", "2026-10-31"),
            ("2026-07-01", "2026-09-30"),
            ("2026-05-01", "2026-07-31"),
        ]:
            rows.append([
                "2026-11-03", "Rolling 3 Months", period, end, "1", "Neighborhood",
                "Allerton", "New York, NY metro area", "10", "20", "5", "500",
            ])
        output = io.StringIO()
        csv.writer(output, lineterminator="\n").writerows(rows)
        content = output.getvalue().encode()
        response = FakeResponse(
            content=content, status=206,
            headers={"Content-Range": f"bytes 0-{len(content)-1}/999999"},
        )
        result = load_redfin({
            "url": "https://redfin.test/data.csv", "metro": "New York, NY metro area",
            "start_date": "2026-06-01", "end_date": "2026-09-30",
            "range_start_bytes": len(content), "range_max_bytes": len(content),
        }, http_for([response]))
        self.assertEqual(len(result.failures), 0)
        self.assertEqual([b.partition_key for b in result.batches], ["period_begin=2026-07-01"])

    def test_world_bank_validates_json(self):
        payload = [
            {"page": 1, "lastupdated": "2026-11-11"},
            [{"date": "2024", "countryiso3code": "USA", "value": 2.95}],
        ]
        result = load_world_bank({
            "url": "https://worldbank.test/v2", "country": "USA",
            "indicator": "FP.CPI.TOTL.ZG", "start_year": 2024, "end_year": 2024,
        }, http_for([FakeResponse(content=json.dumps(payload).encode())]))
        self.assertEqual(len(result.batches), 1)
        self.assertEqual(result.batches[0].rows, 1)
        self.assertEqual(result.batches[0].extension, "json")


class JournalTests(unittest.TestCase):
    def test_repeat_is_idempotent_and_change_creates_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            journal = Journal(Path(tmp) / "journal.sqlite", Path(tmp) / "raw")
            run = journal.start_run("cfg", ["fred"])
            first = journal.save_partition(run, batch())
            second = journal.save_partition(run, batch())
            changed = journal.save_partition(run, batch(content=b"a,b\n1,3\n"))
            journal.finish_run(run)
            files = list((Path(tmp) / "raw").rglob("*.csv"))
            self.assertEqual(first["status"], "success")
            self.assertEqual(second["status"], "skipped")
            self.assertEqual(changed["version"], 2)
            self.assertEqual(len(files), 2)
            versions = journal.connection.execute("SELECT COUNT(*) FROM partition_versions").fetchone()[0]
            self.assertEqual(versions, 2)
            journal.close()

    def test_running_run_is_marked_interrupted(self):
        with tempfile.TemporaryDirectory() as tmp:
            journal = Journal(Path(tmp) / "journal.sqlite", Path(tmp) / "raw")
            first = journal.start_run("a", ["fred"])
            journal.start_run("b", ["fred"])
            status = journal.connection.execute("SELECT status FROM runs WHERE run_id=?", (first,)).fetchone()[0]
            self.assertEqual(status, "interrupted")
            journal.close()


class PipelineTests(unittest.TestCase):
    def test_source_failure_does_not_stop_other_source(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = load_settings("config/settings.yaml")
            settings["paths"] = {
                "raw_dir": str(Path(tmp) / "raw"), "journal": str(Path(tmp) / "journal.sqlite"),
                "lock": str(Path(tmp) / "ingest.lock"),
            }
            settings["sources"]["world_bank"]["enabled"] = False
            settings["sources"]["census"]["enabled"] = False

            def failed_loader(config, http):
                return SourceResult(failures=[FetchFailure(
                    source="redfin", partition_key="fetch", source_url="https://redfin.test",
                    error_type="connection", error_message="test outage", attempts=3,
                    started_at=utc_now(), finished_at=utc_now(),
                )])

            def success_loader(config, http):
                return SourceResult(batches=[batch()])

            result = run_ingest(settings, loaders={
                "redfin": failed_loader, "fred": success_loader,
                "world_bank": success_loader, "census": success_loader,
            })
            self.assertEqual(result["status"], "partial")
            self.assertEqual(len(result["events"]), 2)
            self.assertTrue((Path(tmp) / "raw" / "fred").exists())

    def test_enabled_census_requires_key(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp) / "settings.yaml"
            text = Path("config/settings.yaml").read_text(encoding="utf-8")
            config.write_text(text.replace("census:\n    enabled: false", "census:\n    enabled: true"), encoding="utf-8")
            with self.assertRaises(ConfigError):
                load_settings(config)


if __name__ == "__main__":
    unittest.main()
