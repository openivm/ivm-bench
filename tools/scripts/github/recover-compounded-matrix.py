import collections
import io
import json
import pathlib
import sqlite3
import urllib.parse
import sys
import tarfile
import zipfile


def read_evidence(path):
    with zipfile.ZipFile(path) as archive:
        tar_name = next(name for name in archive.namelist() if name.endswith(".tar.gz"))
        with tarfile.open(fileobj=io.BytesIO(archive.read(tar_name)), mode="r:gz") as saved:
            files = {}
            for member in saved:
                if not member.isfile() or not member.name.endswith(".json"):
                    continue
                if member.name.endswith(("/inputs.json", "compounded-checkpoints.json", "/source-row-counts.json")):
                    files[member.name] = json.load(saved.extractfile(member))
    (checkpoint,) = (v for k, v in files.items() if k.endswith("/compounded-checkpoints.json") or k == "compounded-checkpoints.json")
    candidates = {v["oat_run_id"]: v for k, v in files.items() if k.endswith("/inputs.json")}
    return match_run(checkpoint, candidates)


def read_saved(saved):
    database = saved / "mount/benchmark-state/benchmark.db"
    with sqlite3.connect("file:" + urllib.parse.quote(str(database)) + "?mode=ro", uri=True) as db:
        db.row_factory = sqlite3.Row
        checkpoint = {
            table: [dict(row) for row in db.execute("SELECT * FROM " + table)]
            for table in ("oat_runs", "oat_experiments", "benchmark_runs", "engine_batches")
        }
    candidates = {}
    for inputs in (saved / "mount/oat-state").glob("*/inputs.json"):
        current = json.loads(inputs.read_text())
        candidates[current["oat_run_id"]] = current
    return match_run(checkpoint, candidates)


def match_run(checkpoint, candidates):
    (oat_id,) = (r["id"] for r in checkpoint["oat_runs"] if r["id"] in candidates)
    return checkpoint, oat_id, candidates[oat_id]


dest = pathlib.Path(sys.argv[1])
reference = json.loads(pathlib.Path(sys.argv[2]).read_text())
if len(sys.argv) > 3:
    checkpoint, oat_id, effective = read_saved(pathlib.Path(sys.argv[3]))
else:
    checkpoint, oat_id, effective = read_evidence(dest / "checkpoint.zip")
baseline = reference["baseline"]
rates = baseline["refresh_rates"]
assert rates == ["1", "5", "20"]
expected_batches = set(range(1, baseline["refresh_count"] + 2))
order = baseline["engines"]
assert "risingwave" in order
assert len(effective["experiments"]) == len(reference["experiments"]) == 3
for actual, requested in zip(effective["experiments"], reference["experiments"]):
    for setting in ("scale_factor", "repeated_refresh", "workload", "refresh_count", "engines", "schedule", "refresh_rates"):
        assert actual[setting] == baseline[setting], (setting, actual[setting], baseline[setting])
    assert actual["refresh_pct"] == requested["refresh_pct"]
    assert not actual["feature_flags"]["openivm_validate"]
    assert actual["feature_flags"]["openivm_profile_refresh"]

rows = collections.defaultdict(list)
for batch in checkpoint["engine_batches"]:
    rows[batch["benchmark_id"]].append(batch)
experiments = {}
for run in checkpoint["benchmark_runs"]:
    settings = json.loads(run["config_json"])
    if settings.get("oat_run_id") != oat_id:
        continue
    rate = str(settings["refresh_pct"])
    assert rate in rates and rate not in experiments
    assert settings["benchmark_runs"] == 1
    assert settings["engines"] == order
    experiments[rate] = rows[run["id"]]

summary = {}
resume = []
for experiment in reference["experiments"]:
    rate = experiment["refresh_pct"]
    summary[rate] = {}
    required = []
    for engine in order:
        records = [row for row in experiments.get(rate, []) if row["engine"] == engine]
        good = [row for row in records if row["status"] == "completed" and row["duration_s"] is not None]
        assert not records or {row["batch_num"] for row in records} == expected_batches
        completed = {row["batch_num"] for row in good} == expected_batches
        summary[rate][engine] = {
            "complete": completed,
            "completed_batches": [row["batch_num"] for row in good],
            "statuses": dict(collections.Counter(row["status"] for row in records)),
            "benchmark_id": records[0]["benchmark_id"] if records else None,
        }
        if not completed and engine != "risingwave":
            required.append(engine)
    if required:
        resume.append({**experiment, "engines": required})

(dest/"recovered-matrix.json").write_text(json.dumps(summary, indent=2) + "\n")
(dest/"effective-original-experiment.json").write_text(json.dumps(effective, indent=2) + "\n")
(dest/"original-sqlite-checkpoints.json").write_text(json.dumps(checkpoint, indent=2) + "\n")
reference["baseline"]["engines"] = [engine for engine in order if any(engine in exp["engines"] for exp in resume)]
reference["experiments"] = resume
(dest/"rerun-missing.json").write_text(json.dumps(reference, indent=2) + "\n")
for rate in rates:
    for engine in order:
        item = summary[rate][engine]
        print(f'{rate:>2}% {engine:<21} {len(item["completed_batches"]):>2}/{len(expected_batches)} {item["statuses"]}')
