"""Look up Lakeflow shuffle counters without rerunning the benchmark or any MV."""
import csv
import hashlib
import io
import json
import os
import re
import zipfile
from datetime import datetime, timedelta, timezone
from uuid import UUID

import requests
from sql_catalog import load_sql

ROOT = "mount/results/100/dbt-server/"
COLUMNS = ("run_id", "repetition", "batch", "expected_updates", "linked_updates",
           "matched_updates", "warehouse_statements", "pipeline_statements",
           "measured_statements", "ambiguous_statements", "shuffle_read_bytes")


def archive(run):
    api = f"https://api.github.com/repos/{os.environ['GITHUB_REPOSITORY']}/actions"
    headers = {"Authorization": f"Bearer {os.environ['GITHUB_TOKEN']}"}
    response = requests.get(f"{api}/runs/{run}/artifacts", headers=headers, timeout=30)
    response.raise_for_status()
    # Older IVM-DS jobs used an sf10 artifact label even for SF100 data.
    candidates = [item for item in response.json()["artifacts"]
                  if not item["expired"] and item["name"].startswith("benchmark-results-sf")]
    artifact = next((item for item in candidates if item["name"] == "benchmark-results-sf100"), None)
    if artifact is None:
        artifact, = candidates
    response = requests.get(f"{api}/artifacts/{int(artifact['id'])}/zip", headers=headers, timeout=120)
    response.raise_for_status()
    if artifact.get("digest") and artifact["digest"] != "sha256:" + hashlib.sha256(response.content).hexdigest():
        raise ValueError(f"{run}: artifact digest mismatch")
    return zipfile.ZipFile(io.BytesIO(response.content))


def batches(z):
    # The unnumbered result duplicates the final repetition on multi-run jobs.
    reps = {int(m[1]): m[0] for path in z.namelist()
            if (m := re.fullmatch(ROOT + r"repetition-([1-9][0-9]*)/benchmark-results.json", path))}
    if reps and sorted(reps) != list(range(1, max(reps) + 1)):
        raise ValueError("Missing repetition in benchmark archive")
    for rep, path in sorted(reps.items()) if reps else [(1, ROOT + "benchmark-results.json")]:
        result = json.loads(z.read(path))["engines"]["databricks-enzyme"]
        if not result["batches"]:
            raise ValueError("No Databricks batches")
        for batch in result["batches"]:
            num, extra = int(batch["batch_num"]), batch["extra"]
            if batch["status"] != "completed":
                raise ValueError(f"Unfinished repetition {rep} batch {num}")
            metrics = path.replace("benchmark-results.json", f"databricks-flow-metrics-batch{num}.json")
            if metrics in z.namelist():
                groups = list(json.loads(z.read(metrics))["tables"].values())
                expected = 49
            else:
                pipelines = extra["profiling"]["pipeline_events"]["pipelines"]
                if any(p.get("updates_truncated") or p.get("updates_without_timestamp") for p in pipelines):
                    raise ValueError("Incomplete pipeline update history")
                groups = [p["updates"] for p in pipelines]
                expected = 96
            if len(groups) != expected or not all(groups):
                raise ValueError(f"Missing pipeline in repetition {rep} batch {num}")
            ids = [str(UUID(u["update_id"])) for group in groups for u in group]
            day = datetime.fromtimestamp(extra["wall_window_start_ms"] / 1000, timezone.utc).date()
            yield rep, num, day, ids


def build_query(runs):
    rows, seen, days = [], set(), set()
    for run in runs:
        with archive(run) as z:
            for rep, batch, day, ids in batches(z):
                days.add(day)
                for key in ids:
                    if key in seen:
                        raise ValueError(f"{run}: duplicate update ID")
                    seen.add(key)
                    rows.append(f"({int(run)},{rep},{batch},'{key}')")
    if not rows or len(rows) > 5000 or (max(days) - min(days)).days > 31:
        raise ValueError("Select 1–5000 updates in a 31-day window")
    print(f"Checking {len(rows)} pipeline updates from {len(runs)} runs", flush=True)
    return load_sql("databricks-enzyme", "inline", "dbt_server/services_databricks_enzyme_metrics/refresh_shuffle",
                    updates=",\n".join(rows), since=min(days) - timedelta(days=1), until=max(days) + timedelta(days=2))


def lookup(statement):
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout, StatementState
    from dotenv import dotenv_values

    env = dotenv_values(".env", interpolate=False)
    host = env["DATABRICKS_HOST"]
    client = WorkspaceClient(host=host if "://" in host else f"https://{host}",
                             client_id=env["DATABRICKS_SPN_CLIENT_ID"],
                             client_secret=env["DATABRICKS_SPN_CLIENT_SECRET"], auth_type="oauth-m2m")
    reply = client.statement_execution.execute_statement(
        warehouse_id=env["DATABRICKS_SQL_HTTP_PATH"].rstrip("/").rsplit("/", 1)[-1],
        statement=statement, wait_timeout="50s", on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CANCEL)
    if reply.status.state != StatementState.SUCCEEDED:
        error = reply.status.error
        code = re.search(r"\[([A-Z_0-9.]+)\]", error.message or "") if error else None
        raise RuntimeError(f"History lookup {reply.status.state}: {code[1] if code else getattr(error, 'error_code', '')}")
    if reply.manifest.truncated or reply.manifest.total_row_count != len(reply.result.data_array or []):
        raise ValueError("Incomplete query result")
    return reply.result.data_array


def main():
    with open(os.environ["BENCHMARK_EXPERIMENTS_FILE"]) as source:
        runs = json.load(source)["databricks_metrics_runs"]
    if not isinstance(runs, list) or not 1 <= len(runs) <= 10 or any(type(n) is not int or n <= 0 for n in runs):
        raise ValueError("Expected 1–10 numeric CI run IDs")
    rows = lookup(build_query(runs))
    os.makedirs("ci-results", exist_ok=True)
    with open("ci-results/refresh-metrics.csv", "w", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(COLUMNS)
        for row in rows:
            writer.writerow(row)
            print(f"Run {row[0]} repetition {row[1]} batch {row[2]}: "
                  f"{row[5]}/{row[3]} updates, shuffle bytes {row[-1] if row[-1] is not None else 'unavailable'}")


if __name__ == "__main__":
    main()
