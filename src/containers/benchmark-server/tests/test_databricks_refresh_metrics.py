"""The lookup must preserve missing counters and avoid double-counting."""
import io
import json
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[4] / "tools/scripts/github"))
import databricks_refresh_metrics as metrics


def sample(repetitions=1, ivmds=False):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as archive:
        for rep in range(1, repetitions + 1):
            root = metrics.ROOT + (f"repetition-{rep}/" if repetitions > 1 else "")
            extra = {"wall_window_start_ms": 1798057628569}
            ids = [[{"update_id": str(UUID(int=100 * rep + i))}] for i in range(96 if ivmds else 49)]
            if ivmds:
                extra["profiling"] = {"pipeline_events": {"pipelines": [{"updates": u} for u in ids]}}
            else:
                archive.writestr(root + "databricks-flow-metrics-batch1.json",
                                 json.dumps({"tables": dict(enumerate(ids))}))
            batch = {"batch_num": 1, "status": "completed", "extra": extra}
            result = {"engines": {"databricks-enzyme": {"batches": [batch]}}}
            archive.writestr(root + "benchmark-results.json", json.dumps(result))
        if repetitions > 1:
            archive.writestr(metrics.ROOT + "benchmark-results.json", "ignored summary")
    return zipfile.ZipFile(buf)


class DatabricksRefreshMetricsTest(unittest.TestCase):
    def test_uses_numbered_repetitions_and_both_profile_formats(self):
        with sample(2) as tpcdi, sample(ivmds=True) as ds:
            self.assertEqual([(r, len(ids)) for r, _, _, ids in metrics.batches(tpcdi)], [(1, 49), (2, 49)])
            self.assertEqual([len(ids) for _, _, _, ids in metrics.batches(ds)], [96])

    def test_update_ids_must_not_overlap(self):
        with patch.object(metrics, "archive", side_effect=[sample(), sample()]):
            with self.assertRaisesRegex(ValueError, "duplicate update"):
                metrics.build_query([11, 12])

    def test_coverage_and_totals(self):
        with patch.object(metrics, "archive", return_value=sample()):
            query = metrics.build_query([11]).replace("system.access.table_lineage", "lineage").replace(
                "system.query.history", "history")
        def link(i, statement):
            return dict(workspace_id="w", statement_id=statement, event_date="2026-12-23",
                        entity_metadata={"dlt_pipeline_info": {"dlt_update_id": str(UUID(int=100+i))}})

        def counter(statement, value, kind="SERVERLESS_COMPUTE"):
            return dict(workspace_id="w", statement_id=statement, start_time="2026-12-23",
                        compute={"type": kind}, execution_status="FINISHED", shuffle_read_bytes=value)

        def totals(links, counters):
            with tempfile.TemporaryDirectory() as tmp, duckdb.connect() as db:
                for name, rows in (("lineage", links), ("history", counters)):
                    path = Path(tmp) / (name + '.json')
                    path.write_text(json.dumps(rows))
                    db.read_json(str(path)).create_view(name)
                return dict(zip(metrics.COLUMNS, db.execute(query).fetchone()))

        links = [link(i, str(i)) for i in range(49)] + [link(0, "0"), link(0, "trigger"), link(1, "extra")]
        counters = [counter(str(i), 0) for i in range(49)] + [
            counter("trigger", 900, "WAREHOUSE"), counter("extra", 3, "CLASSIC_COMPUTE")]
        result = totals(links, counters)
        self.assertEqual(result["shuffle_read_bytes"], 3)
        self.assertEqual(result["pipeline_statements"], 50)
        self.assertEqual(result["warehouse_statements"], 1)
        self.assertIsNone(totals(links[3:], counters)["shuffle_read_bytes"])
        self.assertIsNone(totals(links, counters[:-1])["shuffle_read_bytes"])
        self.assertIsNone(totals(links + [link(0, "1")], counters)["shuffle_read_bytes"])
        counters[2]["shuffle_read_bytes"] = None
        self.assertIsNone(totals(links, counters)["shuffle_read_bytes"])
