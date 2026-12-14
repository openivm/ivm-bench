"""Orchestrator mixin that measures one main branch and one PR branch of openivm-spark on the same machine."""

import json
import logging
import os
import shutil
import threading
import time
from typing import Any, Dict, List, Optional

from models.experiments import ExperimentInputs, FeatureFlags, SparkTunables
from models.result import BenchmarkResult
from services import oat_runner, paired, runtime_info
from services.engine_runner import EngineRunner
from services.resource_calc import compute_engine_configs

logger = logging.getLogger(__name__)

SERVER_LOG = "/tmp/benchmark-server.log"
GENERATOR_REVISION_FILE = ".ivmbench-generator-revision"


class PairedRunMixin:
    """Paired protocol: build both branch bundles, generate the inputs once, warm up, then measure each branch.

    Mixed into ``Orchestrator``; it relies on the orchestrator's engine, datagen, teardown and
    result-persistence primitives and adds no new measurement path of its own.
    """

    _paired_plan: Optional[Dict[str, Any]] = None
    _paired_stage: str = "build"
    _paired_images: Dict[str, str] = {}

    def start_paired(self, plan_file: str) -> None:
        plan = paired.load_plan(plan_file)
        with self._lock:
            if self._running:
                raise RuntimeError("Benchmark already running")
            self._running = True
            self._result = BenchmarkResult(status="running", repetition_count=1)
            self._experiments_file = None
            self._experiments = []
            self._oat_run_id = None
            self._oat_per_exp_dicts = []
            self._oat_fatal_validation_error = None
            self._benchmark_id = None
            self._paired_plan = plan
            self._paired_stage = "build"
            self._thread = threading.Thread(target=self._run, daemon=True)
            self._thread.start()

    def _run_paired(self) -> None:
        plan = self._paired_plan
        started = time.time()
        failure: Optional[str] = None
        message: Optional[str] = None
        try:
            os.makedirs(plan["work_dir"], exist_ok=True)
            self._paired_write_state("running")
            self._paired_execute(plan)
        except paired.PairedError as error:
            failure, message = error.stage, str(error)
        except Exception as error:
            failure, message = self._paired_stage, str(error)
            logger.exception("Paired benchmark failed during %s", self._paired_stage)
        self._result.status = "failed" if failure else "completed"
        self._result.total_duration_s = time.time() - started
        if message:
            self._result.error = message
            self.emit(f"[paired] FAILED during {failure}: {message}")
        self._paired_write_state("failed" if failure else "completed", failure)

    def _paired_write_state(self, status: str, failure_stage: Optional[str] = None) -> None:
        state = {"schema": paired.RESULT_SCHEMA, "status": status, "stage": self._paired_stage,
                 "failure_stage": failure_stage}
        path = os.path.join(self._paired_plan["work_dir"], "server-result.json")
        with open(path + ".tmp", "w", encoding="utf-8") as handle:
            json.dump(state, handle)
        os.replace(path + ".tmp", path)

    def _paired_set_stage(self, stage: str) -> None:
        self._paired_stage = stage
        self._paired_write_state("running")
        self.emit(f"=== [paired] {stage} ===")

    def _paired_execute(self, plan: Dict[str, Any]) -> None:
        work = plan["work_dir"]
        scale_factor = plan["scale_factor"]
        repo = self._config.repo_dir

        self._paired_set_stage("build")
        self._paired_reset_mount(scale_factor)
        files = {role: paired.read_role_files(plan["roles"][role]["source_dir"]) for role in paired.ROLES}
        bundles = {}
        for role in paired.ROLES:
            bin_dir = os.path.join(work, "bin", role)
            self._run_spark_openivm_build(
                role=role, build_env=self._paired_build_env(plan, role, files[role]), out_dir=bin_dir,
                image_log=os.path.join(work, "owned-images.txt"),
            )
            bundles[role] = paired.bundle_hashes(bin_dir)
            paired.verify_build_info(bin_dir, plan["roles"][role]["commit_sha"], files[role]["pins"])
        self._build_batch_loader()
        runtime_image = {engine: self._paired_build_runtime(plan, engine) for engine in (paired.WARMUP_ENGINE, paired.ENGINE)}
        self._paired_images = runtime_image
        for role in paired.ROLES:
            bundles[role]["runtime_image"] = runtime_image[paired.ENGINE]
        versions = runtime_info.image_versions(self._paired_runner(paired.ENGINE).image_ids())

        self._paired_set_stage("inputs")
        self._paired_prepare_leg(plan, [paired.WARMUP_ENGINE], datagen=True)
        source = paired.source_manifest(os.path.join(repo, "mount", "raw", str(scale_factor), "delta"))
        generator = self._paired_generator_revision(scale_factor)
        inputs = paired.input_manifest(scale_factor, generator, source, paired.batches(plan))
        self.emit(f"[paired] inputs {source['manifest_sha256'][:23]} ({source['delta_table_count']} Delta tables)")

        self._paired_set_stage("warmup")
        warmup = self._paired_leg(plan, "warmup", paired.WARMUP_ENGINE, source, None)

        role_specs: Dict[str, Dict[str, Any]] = {}
        engine_config: Dict[str, Any] = {}
        for role in paired.ROLES:
            self._paired_set_stage(role)
            engine_config = self._paired_leg(plan, role, paired.ENGINE, source, bundles[role])["engine_config"]
            pins, pin_repos = paired.role_pins(
                plan["roles"][role]["commit_sha"], plan["source_repo"], files[role]["pins"],
                self._paired_bench_pins(generator),
            )
            role_specs[role] = {"pins": pins, "pin_repos": pin_repos, "engine_versions": versions}

        self._paired_set_stage("verify")
        leg_dirs = {role: os.path.join(work, "legs", role) for role in paired.ROLES}
        merge = {role: paired.merge_config(leg_dir) for role, leg_dir in leg_dirs.items()}
        if merge["main"] != merge["pr"]:
            raise paired.PairedError("verify", "The two legs ran with different Delta MERGE settings.")
        self.emit(f"[paired] effective Delta MERGE settings on both legs: {json.dumps(merge['main'], sort_keys=True)}")
        validation = paired.validation_record(plan, leg_dirs)
        if validation["mode"] != "disabled":
            for role, leg_dir in leg_dirs.items():
                summary = [paired.read_validation(leg_dir, batch) for batch in paired.batches(plan)]
                self.emit(f"[paired] {role} digest validation passed: "
                          + ", ".join(f"batch {item['batch']} {item['models_checked']} models" for item in summary))
        context = paired.build_context(
            plan, role_specs, inputs, {**engine_config, **merge["main"]}, plan.get("host", {}), warmup["duration_s"],
            validation,
        )
        with open(os.path.join(work, "paired-context.json"), "w", encoding="utf-8") as handle:
            json.dump(context, handle, indent=2)
        self.emit("[paired] both measured legs completed")

    def _paired_reset_mount(self, scale_factor: int) -> None:
        """Start from an empty mount: the prepared sources must come from this job's own generation."""
        self._teardown_existing()
        self._clean_mount(force_clean_raw=True)
        self._config.scale_factor = scale_factor
        self._pre_create_dirs()

    def _paired_build_env(self, plan: Dict[str, Any], role: str, role_files: Dict[str, Dict[str, str]]) -> Dict[str, str]:
        """Compose build arguments for one branch: its own native pins, target and source revision."""
        env = {key: value for key, value in role_files["pins"].items() if key.startswith(("OPENIVM_", "LPTS_", "DUCKDB_",
               "VCPKG_", "EXTENSION_CI_TOOLS_", "NATIVE_BUILD_JOBS", "SBT_VERSION"))}
        target = role_files["target"]
        scala = target.get("SCALA_VERSION", "2.13.17")
        env.update({
            "SPARK_OPENIVM_REPO": f"https://github.com/{plan['source_repo']}.git",
            "SPARK_OPENIVM_COMMIT": plan["roles"][role]["commit_sha"],
            "SPARK_OPENIVM_TARGET": "spark-4.1",
            "JDK_VERSION": target.get("JDK_VERSION", "21"),
            "SCALA_BINARY_VERSION": ".".join(scala.split(".")[:2]),
        })
        return env

    def _paired_bench_pins(self, generator_revision: str) -> Dict[str, str]:
        pins = {"tpcdi_generator": generator_revision}
        livy = paired.livy_revision(self._config.repo_dir)
        if livy:
            pins["livy"] = livy
        return pins

    def _paired_generator_revision(self, scale_factor: int) -> str:
        path = os.path.join(self._config.repo_dir, "mount", "datagen-cache", str(scale_factor), "digen",
                            GENERATOR_REVISION_FILE)
        try:
            with open(path, encoding="utf-8") as handle:
                revision = handle.read().strip()
        except OSError as error:
            raise paired.PairedError("inputs", "The generated sources do not record their generator revision.") from error
        if not paired.is_commit(revision):
            raise paired.PairedError("inputs", "The recorded generator revision is not a commit.")
        return revision

    def _paired_inputs(self, plan: Dict[str, Any], engine: str) -> ExperimentInputs:
        return ExperimentInputs(
            scale_factor=plan["scale_factor"],
            workload="standard",
            batch_1_pct=paired.BATCH_PCT["1"], batch_2_pct=paired.BATCH_PCT["2"], batch_3_pct=paired.BATCH_PCT["3"],
            legacy_batch_count=len(paired.batches(plan)),
            engines=[engine],
            schedule="serial",
            spark_tunables=SparkTunables(dbt_threads=paired.dbt_threads(plan)),
            feature_flags=FeatureFlags(
                allow_engine_failures=False, openivm_validate=paired.validating(plan) and engine == paired.ENGINE,
                openivm_profile_refresh=True,
                openivm_query_log=True, storage_metrics=True, preserve_raw=True, spark_metrics_capture=False,
            ),
            label=f"paired-{engine}",
        )

    def _paired_runner(self, engine: str) -> EngineRunner:
        return EngineRunner(self._config, compute_engine_configs(self._config)[engine], self.emit, self._benchmark_id)

    def _paired_build_runtime(self, plan: Dict[str, Any], engine: str) -> str:
        """Build the engine runtime images once, before any timed work, and return their identity."""
        self._paired_apply(self._paired_inputs(plan, engine))
        with self._heartbeat(f"paired/{engine}-image"):
            return paired.image_identity(self._paired_runner(engine).build_images())

    def _paired_apply(self, inputs: ExperimentInputs) -> None:
        self._apply_experiment(inputs)
        self._config.prebuilt_images = True
        os.environ["SPARK_OPENIVM_VALIDATE"] = "1" if inputs.feature_flags.openivm_validate else "0"

    def _paired_prepare_leg(self, plan: Dict[str, Any], engines: List[str], datagen: bool = False) -> None:
        """Give the next leg fresh mutable state; the generated Delta sources stay untouched."""
        sf = str(plan["scale_factor"])
        repo = self._config.repo_dir
        inputs = self._paired_inputs(plan, engines[0])
        self._paired_apply(inputs)
        if not datagen:
            self._init_benchmark_run_record_from_config()
        self._teardown_existing()
        self._clean_benchmark_outputs()
        delta = os.path.join(repo, "mount", "raw", sf, "delta")
        leftovers = [os.path.join(repo, "mount", "metrics", sf, engine) for engine in engines]
        if os.path.isdir(delta):
            leftovers += [os.path.join(delta, name) for name in os.listdir(delta) if name.startswith("staging")]
        for path in leftovers:
            shutil.rmtree(path, ignore_errors=True)
        self._pre_create_dirs()
        if datagen:
            self._run_datagen()
            self._record_source_row_counts(0, inputs)

    def _paired_verify(self, plan: Dict[str, Any], source: Dict[str, Any], bin_dir: Optional[str],
                       bundle: Optional[Dict[str, str]], engine: str) -> None:
        repo = self._config.repo_dir
        current = paired.source_manifest(os.path.join(repo, "mount", "raw", str(plan["scale_factor"]), "delta"))
        if current != source:
            raise paired.PairedError("verify", "The generated sources changed after they were prepared.")
        if paired.image_identity(self._paired_runner(engine).image_ids()) != self._paired_images[engine]:
            raise paired.PairedError("verify", "The engine runtime image changed after it was built.")
        if bundle is None:
            return
        actual = paired.bundle_hashes(bin_dir)
        if any(actual[key] != bundle[key] for key in actual):
            raise paired.PairedError("verify", "The OpenIVM bundle changed after it was built.")

    def _paired_leg(self, plan: Dict[str, Any], role: str, engine: str, source: Dict[str, Any],
                    bundle: Optional[Dict[str, str]]) -> Dict[str, Any]:
        """Run one fresh engine pass: vanilla Spark as the unmeasured warm-up, or OpenIVM for one branch."""
        work = plan["work_dir"]
        bin_dir = os.path.join(work, "bin", role) if bundle else None
        self._paired_prepare_leg(plan, [engine])
        self._paired_verify(plan, source, bin_dir, bundle, engine)
        if bin_dir:
            os.environ["SPARK_OPENIVM_BIN_DIR"] = bin_dir
        log_offset = os.path.getsize(SERVER_LOG) if os.path.exists(SERVER_LOG) else 0
        started_at = oat_runner.iso_now()
        started = time.time()
        self._result = BenchmarkResult(status="running", repetition_count=1)
        error: Optional[str] = None
        try:
            self._phase2_benchmark()
        except Exception as exc:
            error = str(exc)
            raise
        finally:
            duration = time.time() - started
            self._result.status = "failed" if error else "completed"
            self._result.total_duration_s = duration
            self._save_benchmark_results()
            self._update_benchmark_run(self._result.status, duration, error)
            if role != "warmup":
                self._paired_capture_leg(plan, role, engine, bundle, source, started_at, duration, log_offset, error)
        self.emit(f"[paired] {role} leg completed in {duration:.1f}s")
        return {"duration_s": duration, "engine_config": self._paired_engine_config(plan, engine)}

    def _paired_engine_config(self, plan: Dict[str, Any], engine: str) -> Dict[str, Any]:
        config = compute_engine_configs(self._config)[engine]
        return {
            "dbt_threads": paired.dbt_threads(plan), "schedule": "serial", "batches": paired.batches(plan),
            "container_cpu_limit": int(config.main_resources.cpus),
            "container_memory_limit_gb": int(config.main_resources.memory_gb),
            "openivm_validate": paired.validating(plan) and engine == paired.ENGINE,
            "openivm_profile_refresh": True, "openivm_query_log": True,
            "storage_metrics": True, "spark_metrics_capture": False,
        }

    def _paired_capture_leg(self, plan: Dict[str, Any], role: str, engine: str, bundle: Optional[Dict[str, str]],
                            source: Dict[str, Any], started_at: str, duration: float, log_offset: int,
                            error: Optional[str]) -> None:
        """Copy what the converter reads out of the shared mount before the next leg wipes it."""
        sf = str(plan["scale_factor"])
        repo = self._config.repo_dir
        leg_dir = os.path.join(plan["work_dir"], "legs", role)
        results = os.path.join(repo, "mount", "results", sf, "dbt-server")
        target = os.path.join(leg_dir, "dbt-server")
        os.makedirs(target, exist_ok=True)
        if os.path.isdir(results):
            for name in os.listdir(results):
                if os.path.isfile(os.path.join(results, name)):
                    shutil.copy2(os.path.join(results, name), os.path.join(target, name))
        stats = os.path.join(repo, "mount", "stats", sf, engine, "container_stats.jsonl")
        if os.path.isfile(stats):
            shutil.copy2(stats, os.path.join(leg_dir, "container_stats.jsonl"))
        if os.path.exists(SERVER_LOG):
            with open(SERVER_LOG, "rb") as source_log, open(os.path.join(leg_dir, "benchmark-server.log"), "wb") as out:
                source_log.seek(log_offset)
                shutil.copyfileobj(source_log, out)
        inputs = self._paired_inputs(plan, engine)
        experiment = oat_runner.build_per_experiment_dict(
            exp_idx=0 if role == "main" else 1, inputs=inputs, result=self._result,
            status=self._result.status, started_at=started_at, ended_at=oat_runner.iso_now(),
            wall_clock_s=duration, disk_free_pct=oat_runner.disk_check_pct_free(repo),
            error=error, skip_reason=None, repo_dir=repo, benchmark_id=self._benchmark_id,
        )
        with open(os.path.join(leg_dir, "experiment.json"), "w", encoding="utf-8") as handle:
            json.dump(experiment, handle, indent=2)
        leg = {"schema": paired.LEG_SCHEMA, "role": role, "started_at": started_at,
               "verified": {"manifest_sha256": source["manifest_sha256"], "artifact_hashes": bundle or {}}}
        with open(os.path.join(leg_dir, "leg.json"), "w", encoding="utf-8") as handle:
            json.dump(leg, handle, indent=2)
