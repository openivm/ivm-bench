"""Microsoft Fabric source-cache + Environment endpoints for the
``fabric-openivm-jvm-35`` / ``fabric-jvm-35`` engines.

The benchmark-server calls these around each dbt build:

  - POST /environment/fabric/refresh
        Upload the openivm JAR + push a fresh Spark config into Environment
        "35", then publish. openivm engine only, before batch 1.
  - POST /sources/fabric/init/<sf>
        azcopy-stage the batch-1 + initial-staging + audit Delta dirs into the
        lakehouse ``Files/_shared_cache/tpcdi_raw_cache/sf=<N>/`` cache.
  - POST /sources/fabric/append/<batch_num>/<sf>
        azcopy-stage the per-batch staging increment into the cache.
  - POST /sources/fabric/cleanup
        Blow-up: drop everything under ``Tables/`` + the openivm state under
        ``Files/_openivm`` so the next experiment starts clean.
  - POST /sources/fabric/cleanup-cache/<sf>
        Drop the ``sf=<sf>`` cache subdir (used when the SF changes).

The source-table CREATE/INSERT SQL itself runs inside the dbt Livy session via
the ``load_fabric_sources`` on-run-start macro. The standard /run/<engine>
route handles the dbt build.
"""

import logging
from pathlib import Path

from flask import Blueprint, Flask, jsonify, request

from handlers.base import BaseHandler
from services import fabric

logger = logging.getLogger(__name__)

bp = Blueprint("fabric", __name__)


@bp.route("/environment/fabric/provision", methods=["POST"])
def provision():
    """Batch-1: sweep orphaned resources, resolve the shared cache lakehouse,
    create a fresh compute lakehouse + environment, and (openivm) publish the
    JAR + config. Body: ``{"openivm": bool}``."""
    body = request.get_json(silent=True) or {}
    openivm = bool(body.get("openivm", False))
    try:
        return jsonify(fabric.provision_run(openivm)), 200
    except Exception as e:
        logger.exception("[fabric] provision failed")
        return jsonify({"status": "error", "error": str(e)}), 500


def _valid_models(models):
    if isinstance(models, list) and all(
            (isinstance(m, str) and m) or (isinstance(m, dict) and isinstance(m.get("name"), str) and m["name"]
                                           and isinstance(m.get("statements", []), list)) for m in models):
        return models
    return None


@bp.route("/metrics/fabric/spark-history/<int:batch_num>", methods=["POST"])
def spark_history(batch_num):
    body = request.get_json(silent=True) or {}
    window_start_ms, window_end_ms = (body.get(k) for k in ("window_start_ms", "window_end_ms"))
    if not isinstance(window_start_ms, int):
        window_start_ms = None
    if not isinstance(window_end_ms, int):
        window_end_ms = None
    path = Path(f"/data/stats/fabric-spark-history-batch{batch_num}.jsonl.gz")
    return jsonify(fabric.export_spark_history(path, window_start_ms, window_end_ms,
                                               _valid_models(body.get("models")))), 200


@bp.route("/metrics/fabric/spark-history/final", methods=["POST"])
def spark_history_final():
    """Once per run, after all validation and before teardown: the event log of the
    run's own completed application, reconciled against each batch."""
    body = request.get_json(silent=True) or {}
    batches = []
    for batch in body.get("batches") or []:
        if not isinstance(batch, dict) or not isinstance(batch.get("batch_num"), int):
            continue
        batches.append({"batch_num": batch["batch_num"],
                        "window_start_ms": batch.get("window_start_ms") if isinstance(
                            batch.get("window_start_ms"), int) else None,
                        "window_end_ms": batch.get("window_end_ms") if isinstance(
                            batch.get("window_end_ms"), int) else None,
                        "models": _valid_models(batch.get("models")),
                        "caller_evidence": batch.get("caller_evidence") if batch.get("caller_evidence") in (
                            "maintenance_spans", "model_names") else "unspecified"})
    return jsonify(fabric.capture_final_spark_history(str(body.get("engine", "")), batches)), 200


@bp.route("/environment/fabric/teardown", methods=["POST"])
def teardown():
    try:
        return jsonify(fabric.teardown_run()), 200
    except Exception as e:
        logger.exception("[fabric] teardown failed")
        return jsonify({"status": "error", "error": str(e)}), 500


@bp.route("/environment/fabric/sweep-stale", methods=["POST"])
def sweep_stale():
    try:
        return jsonify(fabric.sweep_stale_resources()), 200
    except Exception as e:
        logger.exception("[fabric] sweep-stale failed")
        return jsonify({"status": "error", "error": str(e)}), 500


@bp.route("/environment/fabric/refresh", methods=["POST"])
def refresh_environment():
    try:
        return jsonify(fabric.refresh_environment()), 200
    except Exception as e:
        logger.exception("[fabric] environment refresh failed")
        return jsonify({"status": "error", "error": str(e)}), 500


@bp.route("/sources/fabric/init/<int:sf>", methods=["POST"])
def init(sf: int):
    try:
        return jsonify(fabric.seed_cache_init(sf)), 200
    except Exception as e:
        logger.exception("[fabric] cache init sf=%d failed", sf)
        return jsonify({"status": "error", "error": str(e)}), 500


@bp.route("/sources/fabric/append/<int:batch_num>/<int:sf>", methods=["POST"])
def append(batch_num: int, sf: int):
    try:
        return jsonify(fabric.seed_cache_batch(sf, batch_num)), 200
    except Exception as e:
        logger.exception("[fabric] cache append batch=%d sf=%d failed", batch_num, sf)
        return jsonify({"status": "error", "error": str(e)}), 500


@bp.route("/sources/fabric/cleanup", methods=["POST"])
def cleanup():
    try:
        return jsonify(fabric.cleanup_tables_and_state()), 200
    except Exception as e:
        logger.exception("[fabric] cleanup failed")
        return jsonify({"status": "error", "error": str(e)}), 500


@bp.route("/sources/fabric/cleanup-cache/<int:sf>", methods=["POST"])
def cleanup_cache(sf: int):
    try:
        return jsonify(fabric.cleanup_cache_for_sf(sf)), 200
    except Exception as e:
        logger.exception("[fabric] cleanup-cache sf=%d failed", sf)
        return jsonify({"status": "error", "error": str(e)}), 500


class FabricHandler(BaseHandler):
    def register(self, app: Flask) -> None:
        app.register_blueprint(bp)
