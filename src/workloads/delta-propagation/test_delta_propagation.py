"""Bag differences, zero-input handling and propagation classification."""

import csv
import json
import tempfile
import unittest
from pathlib import Path

import duckdb

import delta_propagation as dp


class Toy:
    """Two sources and four models; batches append to ``events`` only."""
    name = "toy"

    def __init__(self, batches):
        self._batches = batches

    def models(self):
        return [dp.Node("totals", "totals", ["events"], "agg"),
                dp.Node("large", "large", ["events"], "filter"),
                dp.Node("labels", "labels", ["static"], "dim"),
                dp.Node("joined", "joined", ["totals", "labels"], "fact")]

    def sources(self):
        return [dp.Node("events", "events", kind="source"), dp.Node("static", "static", kind="source")]

    def batches(self):
        return list(range(1, len(self._batches) + 1))

    def configuration(self):
        return {"toy": True}

    def advance(self, connection, number):
        if number == 1:
            connection.execute("CREATE TABLE events (k INTEGER, v INTEGER)")
            connection.execute("CREATE TABLE static AS SELECT * FROM (VALUES (1, 'one'), (2, 'two')) t(k, label)")
        for row in self._batches[number - 1]:
            connection.execute("INSERT INTO events VALUES (?, ?)", row)

    def build(self, connection):
        connection.execute("CREATE OR REPLACE TABLE totals AS SELECT k, sum(v) AS total FROM events GROUP BY k")
        connection.execute("CREATE OR REPLACE TABLE large AS SELECT k, v FROM events WHERE v > 100")
        connection.execute("CREATE OR REPLACE TABLE labels AS SELECT * FROM static")
        connection.execute("CREATE OR REPLACE TABLE joined AS SELECT t.k, t.total, l.label FROM totals t JOIN labels l USING (k)")


class BagDifferenceTests(unittest.TestCase):
    def test_duplicates_count_once_per_copy(self):
        with duckdb.connect() as connection:
            connection.execute("CREATE TABLE before AS SELECT * FROM (VALUES ('a'), ('a'), ('b')) t(x)")
            connection.execute("CREATE TABLE after AS SELECT * FROM (VALUES ('a'), ('b'), ('b'), ('c')) t(x)")
            self.assertEqual(dp.bag_difference(connection, "after", "before"), (2, 1))
            # Set semantics would report no retraction and one insert.
            connection.execute("CREATE TABLE tripled AS SELECT * FROM (VALUES ('a'), ('a'), ('a'), ('b')) t(x)")
            self.assertEqual(dp.bag_difference(connection, "tripled", "before"), (1, 0))

    def test_unchanged_outputs_with_duplicates_nulls_and_float_noise(self):
        with duckdb.connect() as connection:
            connection.execute("CREATE TABLE before AS SELECT * FROM (VALUES (1, NULL, 0.3::DOUBLE), (1, NULL, 0.3::DOUBLE)) t(k, n, f)")
            connection.execute("CREATE TABLE after AS SELECT k, n, CASE WHEN k = 1 THEN 0.1::DOUBLE + 0.2::DOUBLE END AS f FROM before")
            self.assertNotEqual(connection.execute("SELECT 0.1::DOUBLE + 0.2::DOUBLE = 0.3::DOUBLE").fetchone()[0], True)
            self.assertEqual(dp.bag_difference(connection, "after", "before"), (0, 0))
            self.assertEqual(dp.bag_difference(connection, "before", "before"), (0, 0))

    def test_zero_input_handling(self):
        self.assertIsNone(dp.amplification(0, 0))
        self.assertIsNone(dp.amplification(4, 0))
        self.assertEqual(dp.amplification(0, 3), 0)
        self.assertEqual(dp.amplification(6, 3), 2)
        self.assertEqual(dp.classify(False, 0, 0), "unreached")
        self.assertEqual(dp.classify(True, 0, 0), "quiescent")
        self.assertEqual(dp.classify(True, 2, 0), "absorbed")
        self.assertEqual(dp.classify(True, 2, 5), "propagated")
        self.assertEqual(dp.classify(False, 0, 1), "spontaneous")
        self.assertEqual(dp.classify(True, 0, 1), "spontaneous")


class AnalysisTests(unittest.TestCase):
    def analyze(self, batches):
        with duckdb.connect() as connection:
            return dp.analyze(connection, Toy(batches), "toy", log=None)

    def test_append_only_input_retracts_aggregates_and_filters_absorb(self):
        summary, models, edges = self.analyze([[(1, 10), (2, 20)], [(1, 5)], [(3, 1)]])
        rows = {(row["batch"], row["model"]): row for row in models}
        second = summary["batches"][1]
        self.assertTrue(second["append_only_input"])
        self.assertEqual((second["source_inserted"], second["source_retracted"]), (1, 0))
        # sum(v) for k=1 moves from 10 to 15: one retraction and one insertion.
        self.assertEqual((rows[2, "totals"]["inserted"], rows[2, "totals"]["retracted"]), (1, 1))
        self.assertEqual(rows[2, "totals"]["amplification"], 2)
        self.assertEqual(rows[2, "joined"]["status"], "propagated")
        self.assertEqual(rows[2, "large"]["status"], "absorbed")
        self.assertTrue(rows[2, "large"]["zero_output_despite_input"])
        self.assertEqual(rows[2, "large"]["amplification"], 0)
        self.assertEqual(rows[2, "labels"]["status"], "unreached")
        self.assertIsNone(rows[2, "labels"]["amplification"])
        self.assertEqual(second["models_reachable"], 3)
        self.assertEqual(second["models_changed"], 2)
        self.assertEqual(second["models_with_retractions"], 2)
        self.assertEqual(second["edges"], {"inactive": 2, "blocked": 1, "active": 2})
        self.assertEqual(second["end_to_end_amplification"], 4)
        # A new key (k=3) has no label: totals changes, joined absorbs it.
        self.assertEqual(rows[3, "totals"]["retracted"], 0)
        self.assertEqual(rows[3, "joined"]["status"], "absorbed")
        edge = next(edge for edge in edges if edge["batch"] == 3 and edge["child"] == "joined" and edge["parent"] == "totals")
        self.assertEqual((edge["status"], edge["sole_changed_parent"]), ("blocked", True))
        self.assertEqual(summary["stability_check"]["unstable_models"], {})

    def test_empty_batch_is_quiescent_everywhere(self):
        summary, models, _ = self.analyze([[(1, 10)], []])
        self.assertEqual(summary["batches"][1]["source_changes"], 0)
        self.assertFalse(summary["batches"][1]["append_only_input"])
        self.assertIsNone(summary["batches"][1]["end_to_end_amplification"])
        self.assertEqual({row["status"] for row in models}, {"unreached"})

    def test_exports_aggregates_only(self):
        summary, models, edges = self.analyze([[(1, 10)], [(1, 1)]])
        with tempfile.TemporaryDirectory() as folder:
            dp.write_outputs(folder, summary, models, edges)
            with (Path(folder) / "models.csv").open() as handle:
                header = next(csv.reader(handle))
            self.assertEqual(tuple(header), dp.MODEL_FIELDS)
            self.assertEqual(json.loads((Path(folder) / "summary.json").read_text())["models"], 4)
            # Counts and names only: no source or model values are exported.
            text = (Path(folder) / "models.csv").read_text() + (Path(folder) / "edges.csv").read_text()
            self.assertNotIn("one", text)

    def test_unknown_parent_is_rejected(self):
        class Broken(Toy):
            def models(self):
                return [dp.Node("orphan", "orphan", ["missing"])]
        with duckdb.connect() as connection, self.assertRaisesRegex(ValueError, "unknown relations"):
            dp.analyze(connection, Broken([[]]), log=None)

    def test_spark_column_lists_split_nested_types(self):
        self.assertEqual(dp.spark_columns("a STRING,b STRUCT<x: BIGINT, y: STRUCT<z: INT>>,c DOUBLE"),
                         [("a", "STRING"), ("b", 'STRUCT("x" BIGINT, "y" STRUCT("z" INT))'), ("c", "DOUBLE")])


if __name__ == "__main__":
    unittest.main()
