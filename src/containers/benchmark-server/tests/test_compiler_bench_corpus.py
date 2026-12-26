import csv
import sys
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path


BENCHMARK_SERVER = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCHMARK_SERVER))

from services.compiler_bench_corpus import (  # noqa: E402
    CorpusPaths,
    CorpusQuery,
    Translator,
    _cache_key,
    _render_type,
    prepare,
    read_corpus,
    tpcc_delta_pool,
)


class ReadCorpusTest(unittest.TestCase):
    def test_ducklake_queries_are_always_included_and_storage_agnostic(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "query_0001.sql").write_text(
                "SELECT * FROM WAREHOUSE;\n", encoding="utf-8"
            )
            (root / "ducklake_0001.sql").write_text(
                "SELECT * FROM dl.WAREHOUSE JOIN DL.DISTRICT USING (W_ID);\n",
                encoding="utf-8",
            )

            queries = read_corpus(root)

        self.assertEqual(
            [query.name for query in queries],
            ["ducklake_0001", "query_0001"],
        )
        self.assertEqual(
            queries[0].sql,
            "SELECT * FROM WAREHOUSE JOIN DISTRICT USING (W_ID)",
        )


class ResilientTranslationTest(unittest.TestCase):
    def test_delta_pool_cache_key_changes_with_scale(self):
        query = [CorpusQuery("q", "SELECT 1", {})]
        self.assertNotEqual(
            _cache_key(["feldera"], query, "lpts", 1),
            _cache_key(["feldera"], query, "lpts", 3),
        )

    def test_sf3_history_inserts_use_a_warehouse_id_in_every_dialect(self):
        for engine in ("duckdb-openivm", "spark-openivm", "databricks-enzyme", "feldera"):
            with self.subTest(engine=engine):
                deltas = tpcc_delta_pool(3, engine)
                inserts = [sql for sql in deltas if sql.startswith("INSERT INTO HISTORY")]
                self.assertEqual(len(inserts), 55)
                for sql in inserts:
                    self.assertRegex(sql, r"VALUES \(\d+, \d+, ([1-3]), \d+, \1,")
                self.assertNotRegex("\n".join(deltas), r"\{[a-z_]+\}")

    def test_feldera_schema_uses_supported_numeric_type_names(self):
        self.assertEqual(_render_type("FLOAT", "feldera"), "REAL")
        self.assertEqual(_render_type("INT", "feldera"), "INTEGER")

    def test_translation_wraps_query_to_make_duplicate_outputs_unique(self):
        translator = Translator("duckdb", "lpts", [])
        script = translator._script(
            [CorpusQuery(name="dup", sql="SELECT a, a FROM t", meta={})],
            "spark",
        )

        self.assertIn(
            "PRAGMA lpts('SELECT * FROM (SELECT a, a FROM t) AS __lpts_input');",
            script,
        )

    def test_one_crashing_query_does_not_erase_the_rest_of_its_chunk(self):
        queries = [
            CorpusQuery(name=f"q{i}", sql=f"SELECT {i}", meta={})
            for i in range(8)
        ]
        translator = Translator("duckdb", "lpts", [], chunk_size=8)

        def fake_run(chunk, dialect):
            names = [query.name for query in chunk]
            if "q3" not in names:
                return {query.name: (True, query.sql) for query in chunk}
            crash = names.index("q3")
            return {
                query.name: (
                    (True, query.sql)
                    if index < crash
                    else (False, "translation failed")
                )
                for index, query in enumerate(chunk)
            }

        translator._run_chunk = fake_run
        result = translator.translate(queries, "duckdb")

        self.assertEqual(result["q3"], (False, "translation failed"))
        for query in queries[:3] + queries[4:]:
            self.assertEqual(result[query.name], (True, query.sql))


class NativeDuckDBCorpusTest(unittest.TestCase):
    def test_coverage_shards_partition_the_ordered_corpus(self):
        with tempfile.TemporaryDirectory() as directory:
            paths = CorpusPaths.from_repo(directory)
            paths.duckdb_bin.parent.mkdir(parents=True)
            paths.duckdb_bin.touch()
            paths.corpus_src.mkdir(parents=True)
            for i in reversed(range(5)):
                (paths.corpus_src / f"query_{i:04d}.sql").write_text(f"SELECT {i};\n")
            results = []
            for offset in range(0, 5, 2):
                meta = prepare(repo_dir=directory, engines=["duckdb"],
                               query_offset=offset, limit=2)
                with (paths.root / "duckdb" / "translation.csv").open() as stream:
                    names = [row["query_name"] for row in csv.DictReader(stream)]
                self.assertEqual(len(names), meta["query_count"])
                results.extend(names)
            self.assertEqual(results, [f"query_{i:04d}" for i in range(5)])

    def test_feldera_retry_keeps_native_sql_for_the_selected_shard(self):
        with tempfile.TemporaryDirectory() as directory:
            paths = CorpusPaths.from_repo(directory)
            for binary in (paths.duckdb_bin, paths.lpts_extension):
                binary.parent.mkdir(parents=True)
                binary.touch()
            paths.corpus_src.mkdir(parents=True)
            for name in ("q1", "q2"):
                (paths.corpus_src / f"{name}.sql").write_text(f"SELECT 1 AS {name};")
            with patch.object(Translator, "translate", return_value={"q2": (True, "SELECT 1 AS submitted")}):
                prepare(repo_dir=directory, engines=["feldera"], query_offset=1, limit=1)
            folder = paths.root / "feldera"
            self.assertEqual((folder / "queries/q2.sql").read_text().strip(), "SELECT 1 AS submitted")
            self.assertEqual((folder / "reference_queries/q2.sql").read_text().strip(), "SELECT 1 AS q2")
            self.assertFalse((folder / "reference_queries/q1.sql").exists())

    def test_duckdb_uses_source_sql_without_lpts(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            mount = root / "mount"
            paths = CorpusPaths.from_repo(root)
            paths.duckdb_bin.parent.mkdir(parents=True)
            paths.duckdb_bin.write_text("unused", encoding="utf-8")
            paths.corpus_src.mkdir(parents=True)
            (paths.corpus_src / "query_0001.sql").write_text(
                "SELECT * FROM WAREHOUSE;\n", encoding="utf-8"
            )

            result = prepare(repo_dir=root, engines=["duckdb"], force=True)

            emitted = (
                mount
                / "compiler-bench"
                / "corpus"
                / "duckdb"
                / "queries"
                / "query_0001.sql"
            ).read_text(encoding="utf-8")

        self.assertEqual(result["dialects"]["duckdb"]["translated"], 1)
        self.assertEqual(emitted, "SELECT * FROM WAREHOUSE\n")


if __name__ == "__main__":
    unittest.main()
