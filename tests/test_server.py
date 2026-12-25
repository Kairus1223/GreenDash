import asyncio
import json
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from fastapi import HTTPException

from server import build_history_query, metric_history, metric_payload


class FakePool:
    def __init__(self):
        self.query = None
        self.values = None

    async def fetch(self, query, *values):
        self.query = query
        self.values = values
        return []


class HistoryQueryTests(unittest.TestCase):
    def test_history_query_uses_time_parameters(self):
        start = datetime(2026, 1, 1, tzinfo=timezone(timedelta(hours=3)))
        end = datetime(2026, 1, 2, tzinfo=timezone.utc)

        query, values = build_history_query(start, end, 25)

        self.assertIn("recorded_at >= $1", query)
        self.assertIn("recorded_at <= $2", query)
        self.assertIn("LIMIT $3", query)
        self.assertEqual(values[0], start.astimezone(timezone.utc))
        self.assertEqual(values[1], end)
        self.assertEqual(values[2], 25)
        self.assertNotIn(start.isoformat(), query)

    def test_naive_datetime_is_treated_as_utc(self):
        start = datetime(2026, 1, 1, 12, 0)

        _, values = build_history_query(start, None, 10)

        self.assertEqual(values[0], start.replace(tzinfo=timezone.utc))

    def test_history_endpoint_passes_filters_to_database(self):
        pool = FakePool()
        request = SimpleNamespace(
            app=SimpleNamespace(state=SimpleNamespace(pool=pool))
        )
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        end = datetime(2026, 1, 2, tzinfo=timezone.utc)

        result = asyncio.run(metric_history(request, start, end, 50))

        self.assertEqual(result, [])
        self.assertIn("recorded_at >= $1", pool.query)
        self.assertIn("recorded_at <= $2", pool.query)
        self.assertEqual(pool.values, (start, end, 50))

    def test_history_endpoint_rejects_reversed_range(self):
        pool = FakePool()
        request = SimpleNamespace(
            app=SimpleNamespace(state=SimpleNamespace(pool=pool))
        )
        start = datetime(2026, 1, 2, tzinfo=timezone.utc)
        end = datetime(2026, 1, 1, tzinfo=timezone.utc)

        with self.assertRaises(HTTPException) as error:
            asyncio.run(metric_history(request, start, end, 50))

        self.assertEqual(error.exception.status_code, 422)
        self.assertIsNone(pool.query)


class MetricPayloadTests(unittest.TestCase):
    def test_payload_decodes_stored_processes_and_keeps_dashboard_fields(self):
        recorded_at = datetime(2026, 1, 1, tzinfo=timezone.utc)
        record = {
            "id": 7,
            "recorded_at": recorded_at,
            "host": "test-host",
            "cpu_percent": 42.5,
            "cpu_cores": 8,
            "ram_used_bytes": 100,
            "ram_total_bytes": 200,
            "disk_used_bytes": 300,
            "disk_total_bytes": 400,
            "uptime_seconds": 500,
            "top_processes": json.dumps([{"name": "worker", "mb": 12}]),
        }

        payload = metric_payload(record)

        self.assertEqual(payload["cpu"], 42.5)
        self.assertEqual(payload["ram_used"], 100)
        self.assertEqual(payload["top"], [{"name": "worker", "mb": 12}])
        self.assertEqual(payload["recorded_at"], recorded_at)


if __name__ == "__main__":
    unittest.main()
