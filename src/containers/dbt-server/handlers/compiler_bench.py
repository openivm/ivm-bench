"""compiler-bench routes.

POST starts a run in a background thread and returns a run id; GET polls it.
A corpus run is long (thousands of queries), so it cannot live inside one
request. Results are returned in the response body rather than written to disk:
the benchmark-server owns the artifact layout, as it does for the profile and
query-log exports.
"""

import logging
import os
import threading
import uuid
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import replace
from multiprocessing import get_context
from typing import Dict

from flask import Blueprint, Flask, jsonify, request

from handlers.base import BaseHandler
from services.compiler_bench import (
    CSV_COLUMNS,
    SUMMARY_CSV_COLUMNS,
    CompilerBenchRunner,
    get_adapter,
    load,
    result_to_row,
    summary_to_row,
)

from services.compiler_bench.runner import summarize

logger = logging.getLogger(__name__)

bp = Blueprint("compiler_bench", __name__)

_RUNS: Dict[str, dict] = {}
_RUNS_LOCK = threading.Lock()


def _set(run_id: str, **fields) -> None:
    with _RUNS_LOCK:
        _RUNS.setdefault(run_id, {}).update(fields)


def _enzyme_shard(corpus, options, schema_suffix, volume_path):
    from services.compiler_bench.engines_cloud import DatabricksEnzymeAdapter

    adapter = DatabricksEnzymeAdapter(schema_suffix=schema_suffix, tpcc_volume_path=volume_path)
    runner = CompilerBenchRunner(adapter, corpus, **options)
    try:
        runner.run()
    except Exception:
        adapter.teardown()
        raise
    return runner.results


def _run_parallel_enzyme(run_id, corpus, options, workers):
    from services.compiler_bench.engines_cloud import DatabricksEnzymeAdapter

    # Each process owns its SQL session and mutable source tables. Stage the
    # read-only Parquet once before any worker starts creating tables from it.
    volume_path = DatabricksEnzymeAdapter()._upload_tpcc_data(corpus)
    workers = min(workers, len(corpus.queries))
    chunks = [replace(corpus, queries=corpus.queries[i::workers]) for i in range(workers)]
    by_name = {}
    with ProcessPoolExecutor(max_workers=workers, mp_context=get_context("spawn")) as pool:
        futures = [pool.submit(_enzyme_shard, chunk, options,
                               f"_{run_id[:8]}_{i}", volume_path)
                   for i, chunk in enumerate(chunks)]
        for future in as_completed(futures):
            by_name.update((result.query_name, result) for result in future.result())
            _set(run_id, completed=len(by_name))
    return [by_name[query.name] for query in corpus.queries]


def _execute(run_id: str, engine: str, options: dict) -> None:
    try:
        # The adapters read the storage mode from the environment, matching how
        # every other engine knob reaches them.
        if options["ducklake"]:
            os.environ["COMPILER_BENCH_DUCKLAKE"] = "1"
        corpus = load(engine, limit=options["limit"])
        _set(run_id, status="running", total=len(corpus.queries), completed=0)

        runner_options = {key: options[key] for key in (
            "timeout_s", "delta_batch_size", "verify", "classify_only",
        )}
        if options["workers"] > 1:
            if engine != "databricks-enzyme" or corpus.meta.get("query_suite") == "pairs":
                raise ValueError("parallel workers require the Enzyme coverage corpus")
            results = _run_parallel_enzyme(run_id, corpus, runner_options, options["workers"])
            summary = summarize(results, engine=engine, corpus=corpus,
                                classification_only=options["classify_only"])
            plans = {}
        else:
            runner = CompilerBenchRunner(
                get_adapter(engine), corpus, **runner_options,
                progress=lambda p: _set(run_id, completed=p["completed"]),
            )
            summary = runner.run()
            results, plans = runner.results, runner.plan_artifacts
        _set(
            run_id,
            status="completed",
            summary=summary,
            summary_columns=SUMMARY_CSV_COLUMNS,
            summary_row=summary_to_row(summary),
            columns=CSV_COLUMNS,
            rows=[result_to_row(r) for r in results],
            plan_artifacts=plans,
        )
        logger.info(
            "[compiler-bench] %s completed: %s", engine, summary.get("totals")
        )
    except Exception as exc:
        logger.exception("[compiler-bench] %s failed", engine)
        _set(run_id, status="error", error=str(exc))


@bp.route("/compiler-bench/<engine>", methods=["POST"])
def start(engine: str):
    body = request.get_json(force=True, silent=True) or {}
    options = {
        "limit": int(body.get("limit", 0) or 0),
        "workers": max(1, int(body.get("workers", 1))),
        "timeout_s": float(body.get("timeout_s", 60.0)),
        "delta_batch_size": int(body.get("delta_batch_size", 10)),
        "verify": bool(body.get("verify", True)),
        "classify_only": bool(body.get("classify_only", False)),
        "ducklake": bool(body.get("ducklake", False)),
    }
    run_id = str(uuid.uuid4())
    _set(run_id, status="queued", engine=engine, options=options)
    threading.Thread(
        target=_execute, args=(run_id, engine, options), daemon=True
    ).start()
    return jsonify({"run_id": run_id, "status": "queued", "engine": engine}), 202


@bp.route("/compiler-bench/runs/<run_id>", methods=["GET"])
def get_run(run_id: str):
    with _RUNS_LOCK:
        run = _RUNS.get(run_id)
        payload = dict(run) if run else None
    if payload is None:
        return jsonify({"error": "not found"}), 404
    # Rows are only useful once, and they are large — the caller asks for them
    # explicitly so status polling stays cheap.
    if request.args.get("include_rows", "0") not in ("1", "true", "yes"):
        payload.pop("rows", None)
        payload.pop("plan_artifacts", None)
    return jsonify(payload), 200


class CompilerBenchHandler(BaseHandler):
    def register(self, app: Flask) -> None:
        app.register_blueprint(bp)
