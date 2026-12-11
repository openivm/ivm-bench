"""GCI runs its local-engine preset, narrowed to affected engines on PRs; CI runs what it is asked."""

import os
import json
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml

REPO = Path(__file__).resolve().parents[4]
BENCHMARK_SERVER = REPO / "src/containers/benchmark-server"
sys.path.insert(0, str(BENCHMARK_SERVER))

from models.config import CLOUD_ENGINES, ENGINE_PORTS  # noqa: E402
from models.experiments import parse_experiments_json  # noqa: E402

SELECTOR = REPO / "tools/scripts/github/select-experiments-file.sh"
WORKFLOWS = REPO / ".github/workflows"
GCI_PRESET = "src/containers/benchmark-server/experiments/gci-sf10-local-engines.json"
CI_PRESET = "src/containers/benchmark-server/experiments/ci-sf10-all-engines.json"
ALL_ENGINES = set(ENGINE_PORTS)
LOCAL_ENGINES = ALL_ENGINES - CLOUD_ENGINES
SF100_ENGINES = {"spark", "spark-openivm", "duckdb", "duckdb-openivm", "feldera"}


class ExperimentSelectionTest(unittest.TestCase):
    def select(self, event, override=""):
        with tempfile.TemporaryDirectory() as directory:
            # A leftover PR selector must not steer anything any more.
            selector = Path(directory) / ".github/gci.json"
            selector.parent.mkdir()
            selector.write_text('{"experiments_file": "cost-model-bench.json"}')
            result = subprocess.run(
                ["bash", str(SELECTOR)], cwd=directory, text=True, capture_output=True,
                env={**os.environ, "GITHUB_EVENT_NAME": event, "INPUT_EXPERIMENTS_FILE": override},
            )
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout.strip()

    def test_explicit_file_wins_for_every_event(self):
        for event in ("pull_request", "push", "workflow_dispatch"):
            with self.subTest(event=event):
                self.assertEqual(self.select(event, "custom.json"), "custom.json")

    def test_dispatch_without_a_file_uses_the_inline_knobs(self):
        self.assertEqual(self.select("workflow_dispatch"), "")

    def test_pull_request_ignores_the_retired_gci_json(self):
        self.assertEqual(self.select("pull_request"), "")

    def test_build_selection_uses_all_resolved_experiments(self):
        helper = REPO / "tools/scripts/github/experiment-needs-engine.py"
        for data, expected in (
            ({"baseline": {"engines": ["duckdb"]}, "experiments": [{}]}, "false"),
            ({"baseline": {"engines": ["risingwave"]}, "experiments": [{}]}, "true"),
            ({"baseline": {"engines": ["duckdb"]}, "experiments": [
                {}, {"engines": ["risingwave"]}
            ]}, "true"),
            ({"experiments": [{}]}, "false"),
        ):
            with self.subTest(data=data), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "experiments.json"
                path.write_text(json.dumps(data))
                result = subprocess.run([sys.executable, str(helper), str(path), "risingwave"],
                                        check=True, capture_output=True, text=True)
                self.assertEqual(result.stdout.strip(), expected)


class PresetCoverageTest(unittest.TestCase):
    def scale_matrix(self, event, sf100_only=False, selected_engines="", sf100_validate=False):
        workflow = yaml.load((WORKFLOWS / "gci.yaml").read_text(), Loader=yaml.BaseLoader)
        step = next(step for step in workflow["jobs"]["changes"]["steps"] if step.get("id") == "scales")
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "output"
            result = subprocess.run(
                ["bash", "-euo", "pipefail", "-c", step["run"]],
                text=True, capture_output=True,
                env={**os.environ, "GITHUB_EVENT_NAME": event, "GITHUB_OUTPUT": str(output),
                     "SF100_ONLY": str(sf100_only).lower(), "SELECTED_ENGINES": selected_engines,
                     "SF100_VALIDATE": str(sf100_validate).lower()},
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            return json.loads(output.read_text().strip().split("=", 1)[1])["include"]

    def resolve(self, root, preset, row):
        workflow = yaml.load((WORKFLOWS / "ci.yaml").read_text(), Loader=yaml.BaseLoader)
        step = next(step for step in workflow["jobs"]["benchmark"]["steps"]
                    if step.get("id") == "experiments")
        if not (root / "tools").exists():
            (root / "tools").symlink_to(REPO / "tools", target_is_directory=True)
            python = root / ".runtime/ci-tests/bin/python"
            python.parent.mkdir(parents=True)
            python.symlink_to(sys.executable)
        result = subprocess.run(
            ["bash", "-euo", "pipefail", "-c", step["run"]], cwd=root,
            text=True, capture_output=True,
            env={**os.environ, "GITHUB_EVENT_NAME": "push",
                 "GITHUB_ENV": str(root / "env"), "GITHUB_OUTPUT": str(root / "output"),
                 "INPUT_EXPERIMENTS_FILE": str(preset),
                 "INPUT_EXPERIMENTS_ENGINES": row["engines"],
                 **({"INPUT_EXPERIMENTS_LABEL_PREFIX": row["prefix"]} if "prefix" in row else {}),
                 "INPUT_EXPERIMENTS_OPENIVM_VALIDATE": row["openivm_validate"],
                 "EXPERIMENTS_SCALE_FACTOR": str(row["scale"]), "ALLOW_ENGINE_FAILURES": "true"},
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        filename = "ci-experiments-scale.json" if row["scale"] else "ci-experiments-policy.json"
        return json.loads((root / filename).read_text())

    def test_compiler_phases_can_be_selected_without_changing_scale_or_schedule(self):
        preset = REPO / "src/containers/benchmark-server/experiments/compiler-bench-sf3-paper.json"
        selections = {
            "pairs": (
                "pairs-duckdb", "pairs-spark-feldera", "pairs-enzyme", "pairs-risingwave", "pairs-materialize",
                "pairs-fabric", "pairs-databricks-openivm", "pairs-dbspnet",
            ),
            "pairs-duckdb": ("pairs-duckdb",),
            "pairs-spark-feldera": ("pairs-spark-feldera",),
            "coverage": (
                "coverage-duckdb", "coverage-spark", "coverage-feldera", "coverage-risingwave",
                "coverage-materialize", "coverage-fabric", "coverage-databricks-openivm", "coverage-dbspnet", "coverage-enzyme",
            ),
            "coverage-spark": ("coverage-spark",),
            "coverage-feldera": ("coverage-feldera",),
            "coverage-enzyme": ("coverage-enzyme",),
        }
        for phase, labels in selections.items():
            with self.subTest(phase=phase), tempfile.TemporaryDirectory() as directory:
                resolved = self.resolve(Path(directory), preset, {
                    "engines": "", "scale": "", "openivm_validate": "", "prefix": f"compiler-sf3-{phase}",
                })
                experiments = parse_experiments_json(json.dumps(resolved))
                self.assertEqual([e.label for e in experiments], [f"compiler-sf3-{label}" for label in labels])
                self.assertTrue(all(e.scale_factor == e.compiler_bench.scale_factor == 3 for e in experiments))
                self.assertTrue(all(e.schedule == "serial" for e in experiments))

    def test_scale_matrix_preserves_pr_selection_and_supports_sf100_only_dispatch(self):
        for event, only, engines, validate, scales in (
            ("workflow_dispatch", False, "", False, [10, 100]),
            ("workflow_dispatch", True, "", False, [100]),
            ("workflow_dispatch", True, "", True, [100]),
            ("pull_request", False, "", False, [10]),
            ("pull_request", True, "duckdb,duckdb-openivm", True, [10]),
        ):
            with self.subTest(event=event, only=only, engines=engines, validate=validate):
                rows = self.scale_matrix(event, only, engines, validate)
                self.assertEqual([row["scale"] for row in rows], scales)
                for row in rows:
                    if row["scale"] == 100:
                        self.assertEqual(set(row["engines"].split(",")), SF100_ENGINES)
                        opted_in = event == "workflow_dispatch" and validate
                        self.assertEqual(row["openivm_validate"], "true" if opted_in else "false")
                    else:
                        self.assertEqual(row["engines"], engines if event == "pull_request" else "")
                        self.assertEqual(row["openivm_validate"], "true")

    def test_ci_resolves_the_scale_matrix_without_changing_other_preset_knobs(self):
        rows = self.scale_matrix("workflow_dispatch") + self.scale_matrix("workflow_dispatch", True, sf100_validate=True)
        for row in rows:
            with self.subTest(scale=row["scale"], validate=row["openivm_validate"]), \
                    tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                resolved = self.resolve(root, REPO / GCI_PRESET, row)
                validate = row["openivm_validate"] == "true"
                expected = json.loads((REPO / GCI_PRESET).read_text())
                expected["baseline"]["scale_factor"] = row["scale"]
                expected["baseline"]["feature_flags"]["allow_engine_failures"] = True
                expected["baseline"]["feature_flags"]["openivm_validate"] = validate
                if row["engines"]:
                    expected["baseline"]["engines"] = row["engines"].split(",")
                for experiment in expected["experiments"]:
                    experiment.update(scale_factor=row["scale"],
                                      label=f"GCI SF{row['scale']} standard TPC-DI: local engines")
                self.assertEqual(resolved, expected)
                for experiment in parse_experiments_json(json.dumps(resolved)):
                    self.assertEqual(set(experiment.engines),
                                     SF100_ENGINES if row["scale"] == 100 else LOCAL_ENGINES)
                    self.assertTrue(experiment.feature_flags.allow_engine_failures)
                    self.assertEqual(experiment.feature_flags.openivm_validate, validate)
                    self.assertEqual(experiment.feature_flags.to_compose_env()["OPENIVM_VALIDATE"],
                                     "1" if validate else "0")
                self.assertEqual((root / "output").read_text().strip(),
                                 f"needs_risingwave={'false' if row['scale'] == 100 else 'true'}")

    def test_validation_override_replaces_experiment_level_pins(self):
        sf100 = self.scale_matrix("workflow_dispatch", True)[0]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            preset = json.loads((REPO / GCI_PRESET).read_text())
            preset["experiments"].append({"label": "pinned", "feature_flags": {"openivm_validate": True}})
            (root / "preset.json").write_text(json.dumps(preset))
            resolved = self.resolve(root, root / "preset.json", sf100)
        self.assertEqual(resolved["experiments"][1]["feature_flags"], {"openivm_validate": False})
        self.assertEqual([e.feature_flags.openivm_validate for e in parse_experiments_json(json.dumps(resolved))],
                         [False, False])

    def test_failure_policy_does_not_require_a_scale_override(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            preset = json.loads((REPO / GCI_PRESET).read_text())
            preset["experiments"][0]["feature_flags"] = {"allow_engine_failures": False}
            (root / "preset.json").write_text(json.dumps(preset))
            resolved = self.resolve(root, root / "preset.json",
                                    {"engines": "", "scale": "", "openivm_validate": ""})
        self.assertEqual(resolved["baseline"]["scale_factor"], preset["baseline"]["scale_factor"])
        self.assertTrue(all(e.feature_flags.allow_engine_failures
                            for e in parse_experiments_json(json.dumps(resolved))))

    def engines(self, preset):
        experiments = parse_experiments_json((REPO / preset).read_text(encoding="utf-8"))
        self.assertTrue(experiments)
        for experiment in experiments:
            self.assertEqual(experiment.scale_factor, 10)
            self.assertFalse(experiment.repeated_refresh)
            self.assertEqual(experiment.batch_count, 3)
        return [set(experiment.engines) for experiment in experiments]

    def test_gci_preset_runs_every_local_engine_and_no_cloud_engine(self):
        for engines in self.engines(GCI_PRESET):
            self.assertEqual(engines, LOCAL_ENGINES)

    def test_ci_preset_runs_every_engine(self):
        for engines in self.engines(CI_PRESET):
            self.assertEqual(engines, ALL_ENGINES)

    def test_presets_cannot_be_switched_to_untimed_sweeps_by_environment(self):
        with patch.dict(os.environ, {"COMPILER_BENCH": "1", "COST_MODEL_BENCH": "1"}):
            for preset in (GCI_PRESET, CI_PRESET):
                for experiment in parse_experiments_json((REPO / preset).read_text()):
                    self.assertFalse(experiment.feature_flags.compiler_bench)
                    self.assertFalse(experiment.feature_flags.cost_model_bench)

    def test_gci_is_pinned_to_its_preset_with_explicit_trusted_dispatch(self):
        gci = (WORKFLOWS / "gci.yaml").read_text(encoding="utf-8")
        self.assertIn("uses: ./.github/workflows/ci.yaml", gci)
        self.assertIn(f"experiments_file: {GCI_PRESET}", gci)
        self.assertIn("inputs.trusted_branch", gci)

    def test_ci_inline_default_engines_cover_every_engine(self):
        ci = (WORKFLOWS / "ci.yaml").read_text(encoding="utf-8")
        defaults = re.findall(r"matrix\.config\.engines \|\| '([^']+)'", ci)
        defaults += re.findall(r'(?ms)^      engines:\n.*?default: "([^"]+)"', ci)
        self.assertEqual(len(defaults), 2)
        for default in defaults:
            self.assertEqual(set(default.split(",")), ALL_ENGINES)

    def test_ci_guards_engine_coverage_before_reporting(self):
        ci = (WORKFLOWS / "ci.yaml").read_text(encoding="utf-8")
        guard = ci.index("check-engine-coverage.py")
        self.assertLess(ci.index("src/.scripts/benchmark.sh"), guard)
        self.assertLess(guard, ci.index("post-pr-comment.sh"))

    def test_ci_uses_docker_assigned_dbt_server_ports(self):
        ci = yaml.load((WORKFLOWS / "ci.yaml").read_text(), Loader=yaml.BaseLoader)
        compose = yaml.load(
            (REPO / "docker/docker-compose.benchmark-server.yml").read_text(),
            Loader=yaml.BaseLoader,
        )
        self.assertEqual(ci["jobs"]["benchmark"]["env"]["DBT_SERVER_DYNAMIC_PORT"], "1")
        self.assertEqual(
            compose["services"]["benchmark-server"]["environment"]["DBT_SERVER_DYNAMIC_PORT"],
            "${DBT_SERVER_DYNAMIC_PORT:-0}",
        )

    def test_ci_uses_the_shared_runner_pool(self):
        ci = yaml.load((WORKFLOWS / "ci.yaml").read_text(), Loader=yaml.BaseLoader)
        for trigger in ("workflow_dispatch", "workflow_call"):
            self.assertNotIn("runner", ci["on"][trigger]["inputs"])
        self.assertEqual(ci["jobs"]["benchmark"]["runs-on"], [
            "self-hosted", "Linux", "X64", "ivm-bench-azure",
            "${{ inputs.runner_label || 'ivm-bench-azure' }}",
        ])
        runner_label = ci["on"]["workflow_dispatch"]["inputs"]["runner_label"]
        self.assertEqual(runner_label["default"], "")
        self.assertNotIn("runner_label", ci["on"]["workflow_call"]["inputs"])
        self.assertIn("inputs.runner_label && format('-runner-{0}', inputs.runner_label) || ''", ci["concurrency"]["group"])

    def test_workflow_triggers_keep_pr_main_and_manual_paths_separate(self):
        gci = yaml.load((WORKFLOWS / "gci.yaml").read_text(), Loader=yaml.BaseLoader)
        ci = yaml.load((WORKFLOWS / "ci.yaml").read_text(), Loader=yaml.BaseLoader)
        self.assertEqual(set(gci["on"]), {"pull_request", "workflow_dispatch"})
        self.assertEqual(gci["on"]["workflow_dispatch"]["inputs"]["trusted_branch"]["default"], "false")
        self.assertEqual(gci["on"]["workflow_dispatch"]["inputs"]["sf100_only"]["default"], "false")
        self.assertEqual(gci["on"]["workflow_dispatch"]["inputs"]["sf100_openivm_validate"]["default"], "false")
        self.assertIn("synchronize", gci["on"]["pull_request"]["types"])
        self.assertIn("ready_for_review", gci["on"]["pull_request"]["types"])
        self.assertEqual(set(ci["on"]), {"push", "workflow_dispatch", "workflow_call"})
        push_triggers = {
            path.name: triggers["push"]
            for path in WORKFLOWS.glob("*.y*ml")
            if "push" in (triggers := yaml.load(path.read_text(), Loader=yaml.BaseLoader)["on"])
        }
        self.assertEqual(push_triggers, {"ci.yaml": {"branches": ["main"]}})
        self.assertEqual(ci["on"]["workflow_dispatch"]["inputs"]["post_merge_profile"]["default"], "false")
        self.assertLessEqual(len(ci["on"]["workflow_dispatch"]["inputs"]), 25)
        self.assertIn("experiments_engines", ci["on"]["workflow_call"]["inputs"])
        gci_inputs = gci["jobs"]["engines"]["with"]
        self.assertEqual(
            set(gci_inputs), {"experiments_file", "experiments_engines", "pr_number", "publish_dashboard",
                              "experiments_scale_factor", "experiments_openivm_validate",
                              "allow_engine_failures", "trusted_branch", "timeout_minutes"}
        )
        self.assertEqual(gci_inputs["publish_dashboard"], "${{ needs.changes.outputs.mode == 'full' }}")
        self.assertEqual(gci_inputs["experiments_engines"], "${{ matrix.engines }}")
        self.assertEqual(gci_inputs["experiments_openivm_validate"], "${{ matrix.openivm_validate }}")
        self.assertEqual(gci_inputs["allow_engine_failures"], "true")
        self.assertEqual(gci["jobs"]["engines"]["strategy"]["fail-fast"], "false")
        self.assertEqual(gci["jobs"]["engines"]["strategy"]["matrix"],
                         "${{ fromJSON(needs.changes.outputs.matrix) }}")
        self.assertIn("inputs.experiments_scale_factor", ci["concurrency"]["group"])
        publish = next(step for step in ci["jobs"]["benchmark"]["steps"] if step.get("name") == "Publish dashboard snapshot")
        self.assertNotIn("continue-on-error", publish)
        self.assertIn("inputs.trusted_branch", publish["if"])

    def test_required_check_is_an_always_running_gate(self):
        gate = yaml.load((WORKFLOWS / "gci.yaml").read_text(), Loader=yaml.BaseLoader)["jobs"]["gate"]
        self.assertEqual(gate["name"], "benchmark / benchmark")
        self.assertEqual(set(gate["needs"]), {"changes", "engines", "checks"})
        self.assertTrue(gate["if"].startswith("always()"))

    def test_each_main_push_runs_and_publishes_in_its_own_concurrency_group(self):
        workflow = yaml.load((WORKFLOWS / "ci.yaml").read_text(), Loader=yaml.BaseLoader)
        self.assertIn("format('push-{0}', github.run_id)", workflow["concurrency"]["group"])
        publish = next(
            step for step in yaml.load((WORKFLOWS / "ci.yaml").read_text(), Loader=yaml.BaseLoader)
            ["jobs"]["benchmark"]["steps"] if step.get("name") == "Publish dashboard snapshot"
        )
        self.assertIn("github.event_name == 'push'", publish["if"])

    def test_post_merge_profile_matches_the_full_gci_scale_matrix(self):
        strategy = yaml.load((WORKFLOWS / "ci.yaml").read_text(), Loader=yaml.BaseLoader)["jobs"]["benchmark"]["strategy"]
        self.assertEqual(strategy["fail-fast"], "false")
        profiles = json.loads(re.search(r"fromJSON\('([^']+)'\)", strategy["matrix"]["config"]).group(1))
        self.assertEqual(profiles, [{
            "experiments_file": GCI_PRESET, "experiments_scale_factor": str(row["scale"]),
            **({"experiments_engines": row["engines"]} if row["engines"] else {}),
            "experiments_openivm_validate": row["openivm_validate"],
            "allow_engine_failures": True, "timeout_minutes": "1440", "publish_dashboard": True,
        } for row in self.scale_matrix("workflow_dispatch")])

    def test_dashboard_publisher_records_main_push_provenance(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            subprocess.run(["git", "init", "-q"], cwd=root, check=True)
            subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q",
                            "--allow-empty", "-m", "x"], cwd=root, check=True)
            sha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, check=True,
                                 capture_output=True, text=True).stdout.strip()
            (root / "ci-results").mkdir()
            (root / "ci-results/engine-coverage.json").write_text('{"passed": true}')
            (root / "bin").mkdir()
            (root / "bin/curl").write_text('#!/bin/sh\necho "curl $*" >&2\nexit 7\n')
            (root / "bin/curl").chmod(0o755)
            result = subprocess.run(
                ["bash", str(REPO / "tools/dashboard-ci.sh")], cwd=root, text=True, capture_output=True,
                env={**os.environ, "PATH": f"{root / 'bin'}:{os.environ['PATH']}",
                     "GITHUB_EVENT_NAME": "push", "GITHUB_SHA": sha, "GITHUB_REF": "refs/heads/main",
                     "GITHUB_REPOSITORY": "openivm/ivm-bench", "GITHUB_API_URL": "https://api.invalid",
                     "GH_TOKEN": "token", "RUNNER_TEMP": directory},
            )
        self.assertIn(f"/repos/openivm/ivm-bench/commits/{sha}", result.stderr)


if __name__ == "__main__":
    unittest.main()
