"""Offline logical delta propagation for IVM-DS and TPC-DI.

Rebuilds a full DuckDB reference snapshot of every model after each source
batch, outside any benchmark timing, and measures the exact bag difference of
every source and model between consecutive batches. The analysis is logical:
it counts rows a correct incremental engine must insert into or retract from
each output, independent of how any engine stores or rewrites them. Physical
connector metrics (Delta log rows, files) are a separate concern.

Definitions (per model and batch b > 1, relative to batch b - 1):

* inserted / retracted: |R_b EXCEPT ALL R_{b-1}| and |R_{b-1} EXCEPT ALL R_b|,
  bag semantics, so duplicates count once per copy. FLOAT/DOUBLE columns are
  rounded to 10 decimals first, as in the benchmark's validation, so that
  parallel float summation does not count as a change.
* output_changes = inserted + retracted.
* input_changes: the sum of output_changes over the direct parents (models and
  sources) of the model.
* amplification = output_changes / input_changes. It is undefined (empty) when
  input_changes is 0; it is 0 when changed parents leave the output unchanged.
* dependency barrier: a dbt ordering edge. A model is ``reachable`` in a batch
  when one of its transitive source ancestors changed, so dbt ordering would
  have to visit it.
* data edge: a parent -> child edge is ``active`` when the parent and the child
  both changed, ``blocked`` when the parent changed and the child did not, and
  ``inactive`` when the parent did not change. With several changed parents
  the attribution of a child's change to one parent is not unique;
  ``sole_changed_parent`` marks edges whose attribution is exact.
* status: ``unreached`` (no changed source ancestor), ``quiescent`` (reachable,
  no direct parent changed), ``absorbed`` (a parent changed, output did not),
  ``propagated`` (parent and output changed) or ``spontaneous`` (output
  changed without input change: nondeterminism or a clock dependency).

Exports aggregates only: models.csv (one row per model and batch), edges.csv
(one row per dependency edge and batch) and summary.json.

IVM-DS:
  python delta_propagation.py ivm-ds --manifest PLAN/manifest.json --output-dir OUT
TPC-DI (dbt manifest compiled for the duckdb project, see ``tpcdi-compile``):
  python delta_propagation.py tpcdi-compile --repo REPO --output-dir DBT
  python delta_propagation.py tpcdi --dbt-manifest DBT/target/manifest.json \
      --fixture FIXTURE --output-dir OUT
The TPC-DI fixture layout is schemas/<table>.ddl (Spark column list) and
data/{base,batch2,...}/<table>.csv or .parquet; base creates every source and
later batches append to the staging tables, as TPC-DI incremental batches do.
"""

import argparse
import csv
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
PREVIOUS_SCHEMA = "dp_prev"
FLOAT_TYPES = ("FLOAT", "DOUBLE", "REAL", "FLOAT4", "FLOAT8")
FLOAT_DECIMALS = 10
STATUSES = ("unreached", "quiescent", "absorbed", "propagated", "spontaneous")
MODEL_FIELDS = ("workload", "label", "batch", "model", "layer", "depth", "parents", "changed_parents",
                "output_rows_before", "output_rows", "inserted", "retracted", "output_changes",
                "input_inserted", "input_retracted", "input_changes", "amplification",
                "reachable", "changed", "zero_output_despite_input", "status")
EDGE_FIELDS = ("workload", "label", "batch", "parent", "parent_kind", "child", "parent_changes",
               "child_changes", "status", "sole_changed_parent")


def quote_identifier(name):
    return '"' + name.replace('"', '""') + '"'


def quote_literal(value):
    return "'" + str(value).replace("'", "''") + "'"


@dataclass
class Node:
    name: str
    relation: str
    parents: list = field(default_factory=list)
    layer: str = ""
    kind: str = "model"


def normalized_projection(connection, relation):
    """Select list that rounds floating-point columns; other columns verbatim."""
    columns = connection.execute(f"DESCRIBE SELECT * FROM {relation}").fetchall()
    return ", ".join(
        f"round({quote_identifier(name)}, {FLOAT_DECIMALS}) AS {quote_identifier(name)}"
        if kind.upper() in FLOAT_TYPES else quote_identifier(name)
        for name, kind, *_ in columns)


def bag_difference(connection, current, previous):
    """(inserted, retracted) between two relations with bag semantics."""
    now = normalized_projection(connection, current)
    before = normalized_projection(connection, previous)
    inserted = connection.execute(
        f"SELECT count(*) FROM (SELECT {now} FROM {current} EXCEPT ALL SELECT {before} FROM {previous})").fetchone()[0]
    retracted = connection.execute(
        f"SELECT count(*) FROM (SELECT {before} FROM {previous} EXCEPT ALL SELECT {now} FROM {current})").fetchone()[0]
    return inserted, retracted


def amplification(output_changes, input_changes):
    """Output changes per input change; None when there was no input change."""
    if input_changes == 0:
        return None
    return output_changes / input_changes


def classify(reachable, input_changes, output_changes):
    if output_changes and not input_changes:
        return "spontaneous"
    if not reachable:
        return "unreached"
    if not input_changes:
        return "quiescent"
    return "propagated" if output_changes else "absorbed"


def topological(nodes):
    """Models ordered so every parent model precedes its children."""
    by_name = {node.name: node for node in nodes}
    ordered, state = [], {}

    def visit(name):
        if state.get(name) == "done":
            return
        if state.get(name) == "active":
            raise ValueError(f"dependency cycle at {name}")
        state[name] = "active"
        for parent in by_name[name].parents:
            if parent in by_name:
                visit(parent)
        state[name] = "done"
        ordered.append(by_name[name])

    for node in sorted(nodes, key=lambda node: node.name):
        visit(node.name)
    return ordered


def depths(models, sources):
    depth = {name: 0 for name in sources}
    for model in models:
        depth[model.name] = 1 + max((depth.get(parent, 0) for parent in model.parents), default=0)
    return depth


def ancestors_of(models):
    result = {}
    for model in models:  # topological order
        found = set()
        for parent in model.parents:
            found.add(parent)
            found |= result.get(parent, set())
        result[model.name] = found
    return result


def snapshot(connection, node):
    connection.execute(f"CREATE OR REPLACE TABLE {PREVIOUS_SCHEMA}.{quote_identifier(node.name)} AS SELECT * FROM {node.relation}")


def previous(node):
    return f"{PREVIOUS_SCHEMA}.{quote_identifier(node.name)}"


def row_count(connection, relation):
    return connection.execute(f"SELECT count(*) FROM {relation}").fetchone()[0]


def analyze(connection, workload, label="", stability_check=True, log=lambda line: print(line, flush=True)):
    """Replay every batch, rebuild every model and record exact logical deltas."""
    models, sources = topological(workload.models()), workload.sources()
    source_names = {source.name for source in sources}
    known = source_names | {model.name for model in models}
    for model in models:
        missing = set(model.parents) - known
        if missing:
            raise ValueError(f"{model.name} depends on unknown relations {sorted(missing)}")
    depth, ancestors = depths(models, source_names), ancestors_of(models)
    children = {}
    for model in models:
        for parent in model.parents:
            children.setdefault(parent, []).append(model.name)
    connection.execute(f"CREATE SCHEMA IF NOT EXISTS {PREVIOUS_SCHEMA}")
    model_rows, edge_rows, batches, unstable = [], [], [], {}
    sizes = {}
    for index, number in enumerate(workload.batches()):
        started = time.monotonic()
        workload.advance(connection, number)
        workload.build(connection)
        rebuild_s = time.monotonic() - started
        if index == 0 and stability_check:
            # Rebuilding unchanged inputs must not change any output. Any
            # difference here is nondeterminism and would inflate deltas.
            for model in models:
                snapshot(connection, model)
            workload.build(connection)
            for model in models:
                inserted, retracted = bag_difference(connection, model.relation, previous(model))
                if inserted or retracted:
                    unstable[model.name] = inserted + retracted
        changes, counts = {}, {}
        for node in [*sources, *models]:
            counts[node.name] = row_count(connection, node.relation)
            changes[node.name] = (bag_difference(connection, node.relation, previous(node)) if index else (0, 0))
        if index:
            changed_sources = {name for name in source_names if sum(changes[name])}
            reachable = {model.name for model in models if ancestors[model.name] & changed_sources}
            summary_records = []
            for model in models:
                inserted, retracted = changes[model.name]
                output = inserted + retracted
                changed_parents = [parent for parent in model.parents if sum(changes[parent])]
                input_inserted = sum(changes[parent][0] for parent in model.parents)
                input_retracted = sum(changes[parent][1] for parent in model.parents)
                input_total = input_inserted + input_retracted
                status = classify(model.name in reachable, input_total, output)
                ratio = amplification(output, input_total)
                record = {"workload": workload.name, "label": label, "batch": number, "model": model.name,
                          "layer": model.layer, "depth": depth[model.name], "parents": len(model.parents),
                          "changed_parents": len(changed_parents), "output_rows_before": sizes[model.name],
                          "output_rows": counts[model.name], "inserted": inserted, "retracted": retracted,
                          "output_changes": output, "input_inserted": input_inserted,
                          "input_retracted": input_retracted, "input_changes": input_total,
                          "amplification": ratio, "reachable": model.name in reachable, "changed": bool(output),
                          "zero_output_despite_input": bool(input_total) and not output, "status": status}
                model_rows.append(record)
                summary_records.append(record)
                for parent in model.parents:
                    parent_changes = sum(changes[parent])
                    edge_rows.append({"workload": workload.name, "label": label, "batch": number, "parent": parent,
                                      "parent_kind": "source" if parent in source_names else "model",
                                      "child": model.name, "parent_changes": parent_changes, "child_changes": output,
                                      "status": "inactive" if not parent_changes else "active" if output else "blocked",
                                      "sole_changed_parent": changed_parents == [parent]})
            batches.append(batch_summary(number, sources, changes, summary_records,
                                         [edge for edge in edge_rows if edge["batch"] == number and edge["label"] == label],
                                         rebuild_s))
        else:
            batches.append({"batch": number, "rebuild_s": round(rebuild_s, 3),
                            "source_rows": sum(counts[source.name] for source in sources),
                            "model_rows": sum(counts[model.name] for model in models)})
        for node in [*sources, *models]:
            snapshot(connection, node)
        sizes = counts
        if log:
            log(json.dumps({"workload": workload.name, "label": label, "batch": number,
                            **{key: value for key, value in batches[-1].items()
                               if key in ("source_changes", "models_reachable", "models_changed", "models_with_retractions")}}))
    edges = sum(len(model.parents) for model in models)
    summary = {"workload": workload.name, "label": label, "configuration": workload.configuration(),
               "models": len(models), "sources": len(sources), "dependency_edges": edges,
               "max_depth": max(depth.values(), default=0), "float_decimals": FLOAT_DECIMALS,
               "stability_check": {"enabled": stability_check, "unstable_models": unstable},
               "definitions": definitions(), "batches": batches,
               "layers": layer_summary(model_rows)}
    return summary, model_rows, edge_rows


def batch_summary(number, sources, changes, records, edges, rebuild_s):
    source_inserted = sum(changes[source.name][0] for source in sources)
    source_retracted = sum(changes[source.name][1] for source in sources)
    output_inserted = sum(record["inserted"] for record in records)
    output_retracted = sum(record["retracted"] for record in records)
    ratios = [record["amplification"] for record in records if record["amplification"] is not None]
    status = {name: sum(record["status"] == name for record in records) for name in STATUSES}
    return {
        "batch": number, "rebuild_s": round(rebuild_s, 3),
        "sources_changed": sum(bool(sum(changes[source.name])) for source in sources),
        "source_inserted": source_inserted, "source_retracted": source_retracted,
        "source_changes": source_inserted + source_retracted,
        "append_only_input": source_retracted == 0 and source_inserted > 0,
        "models_reachable": sum(record["reachable"] for record in records),
        "models_changed": sum(record["changed"] for record in records),
        "models_with_retractions": sum(record["retracted"] > 0 for record in records),
        "models_absorbing_input": sum(record["zero_output_despite_input"] for record in records),
        "status_counts": status,
        "output_inserted": output_inserted, "output_retracted": output_retracted,
        "output_changes": output_inserted + output_retracted,
        "end_to_end_amplification": amplification(output_inserted + output_retracted, source_inserted + source_retracted),
        "model_amplification": {"defined": len(ratios),
                                "median": statistics.median(ratios) if ratios else None,
                                "max": max(ratios) if ratios else None,
                                "above_one": sum(ratio > 1 for ratio in ratios)},
        "edges": {kind: sum(edge["status"] == kind for edge in edges) for kind in ("inactive", "blocked", "active")},
        "exactly_attributed_active_edges": sum(edge["status"] == "active" and edge["sole_changed_parent"] for edge in edges),
    }


def layer_summary(records):
    layers = {}
    for record in records:
        entry = layers.setdefault((record["batch"], record["layer"]), {
            "batch": record["batch"], "layer": record["layer"], "models": 0, "reachable": 0, "changed": 0,
            "with_retractions": 0, "inserted": 0, "retracted": 0, "input_changes": 0})
        entry["models"] += 1
        entry["reachable"] += record["reachable"]
        entry["changed"] += record["changed"]
        entry["with_retractions"] += record["retracted"] > 0
        entry["inserted"] += record["inserted"]
        entry["retracted"] += record["retracted"]
        entry["input_changes"] += record["input_changes"]
    return sorted(layers.values(), key=lambda entry: (entry["batch"], entry["layer"]))


def definitions():
    return {"inserted": "|current EXCEPT ALL previous| (bag semantics)",
            "retracted": "|previous EXCEPT ALL current| (bag semantics)",
            "input_changes": "sum of inserted + retracted over direct parents (models and sources)",
            "amplification": "output_changes / input_changes; null when input_changes = 0; 0 when inputs changed and output did not",
            "reachable": "a transitive source ancestor changed (dbt dependency barrier would visit the model)",
            "edge_status": "active: parent and child changed; blocked: parent changed, child did not; inactive: parent unchanged",
            "status": {"unreached": "no changed source ancestor", "quiescent": "reachable, no direct parent changed",
                       "absorbed": "direct parents changed, output unchanged", "propagated": "parents and output changed",
                       "spontaneous": "output changed without parent change (nondeterminism or clock)"},
            "float_normalization": f"FLOAT/DOUBLE columns rounded to {FLOAT_DECIMALS} decimals before comparison"}


def write_outputs(directory, summary, models, edges):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    for name, rows, fields in (("models.csv", models, MODEL_FIELDS), ("edges.csv", edges, EDGE_FIELDS)):
        with (directory / name).open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            for row in rows:
                writer.writerow({key: "" if row[key] is None else row[key] for key in fields})
    (directory / "summary.json").write_text(json.dumps(summary, indent=2, default=str) + "\n")


# IVM-DS ---------------------------------------------------------------------

class IvmDs:
    """An IVM-DS mutation plan, replayed with the workload's own source images."""
    name = "ivm-ds"

    def __init__(self, manifest_path, workload_dir=None, cohort="all"):
        workload_dir = Path(workload_dir or HERE.parent / "extended-tpcds")
        if str(workload_dir) not in sys.path:
            sys.path.insert(0, str(workload_dir))
        import mutations
        import pipeline
        self.mutations, self.pipeline, self.cohort = mutations, pipeline, cohort
        self.manifest_path = Path(manifest_path)
        self.manifest = json.loads(self.manifest_path.read_text())
        config = self.manifest["source_configuration"]
        names = pipeline.selected_models()
        source_names = list(mutations.sources())
        layers = {name: row["layer"] for name, row in pipeline.mapping().items()}
        with duckdb.connect() as connection:
            referenced = {name: set(connection.get_table_names(pipeline.render_model(name, config, cohort)))
                          for name in names}
        known = set(names) | set(source_names)
        self._models = [Node(name, quote_identifier(name), sorted(referenced[name] & known), layers.get(name, ""))
                        for name in names]
        self._sources = [Node(name, quote_identifier(name), kind="source", layer="source") for name in source_names]

    def models(self):
        return self._models

    def sources(self):
        return self._sources

    def batches(self):
        return [1, *[batch["number"] for batch in self.manifest["batches"]]]

    def configuration(self):
        settings = self.manifest["settings"]
        source = self.manifest["source_configuration"]
        return {"plan_id": self.manifest["plan_id"], "dataset_id": source.get("dataset_id"),
                "scale": source.get("scale"), "base_scale_factor": source.get("base_scale_factor"),
                "skew": source.get("skew"), "mode": settings.get("mode"), "steps": settings.get("steps"),
                "change_target": settings.get("change_target", "default"), "query_cohort": self.cohort,
                "mutation_cohort": settings.get("mutation_cohort")}

    def connect(self, directory):
        return duckdb.connect(str(Path(directory) / "work.duckdb"))

    def advance(self, connection, number):
        if number == 1:
            self.mutations.load_initial(connection, self.manifest, self.manifest_path.parent)
        else:
            batch = self.manifest["batches"][number - 2]
            self.mutations.apply_batch(connection, self.manifest, self.manifest_path.parent, batch)

    def build(self, connection):
        self.pipeline.build(connection, None, self.cohort)


# TPC-DI ---------------------------------------------------------------------

def spark_columns(ddl):
    """Split a Spark column list into (name, DuckDB type) pairs."""
    parts, depth, current = [], 0, ""
    for character in ddl:
        depth += character in "<("
        depth -= character in ">)"
        if character == "," and depth == 0:
            parts.append(current)
            current = ""
        else:
            current += character
    parts.append(current)
    columns = []
    for part in parts:
        name, kind = part.strip().split(" ", 1)
        if "STRUCT<" in kind:
            kind = re.sub(r"(\w+): ", r'"\1" ', kind).replace("<", "(").replace(">", ")")
        columns.append((name, kind))
    return columns


class TpcDi:
    """TPC-DI dbt models compiled for DuckDB over a staged source fixture."""
    name = "tpcdi"
    catalog = "ducklake"

    def __init__(self, dbt_manifest, fixture):
        manifest = json.loads(Path(dbt_manifest).read_text())
        self.fixture = Path(fixture)
        nodes = {key: node for key, node in manifest["nodes"].items() if node["resource_type"] == "model"}
        self.source_ids = {key: source for key, source in manifest["sources"].items()}

        def direct(key):
            # Ephemeral models are inlined into their consumers' compiled SQL.
            result = []
            for parent in nodes[key]["depends_on"]["nodes"]:
                if parent in nodes and nodes[parent]["config"]["materialized"] == "ephemeral":
                    result.extend(direct(parent))
                elif parent in nodes:
                    result.append(nodes[parent]["name"])
                elif parent in self.source_ids:
                    result.append(self.source_ids[parent]["name"])
            return sorted(set(result))

        self._models = [Node(node["name"], node["relation_name"], direct(key), node["schema"])
                        for key, node in nodes.items() if node["config"]["materialized"] != "ephemeral"]
        self.sql = {node["name"]: node["compiled_code"] for node in nodes.values()}
        self._sources = [Node(source["name"], source["relation_name"], kind="source", layer="source")
                         for source in self.source_ids.values()]
        self.schemas = {source["schema"] for source in self.source_ids.values()} | {model.layer for model in self._models}
        directories = sorted((path.name for path in (self.fixture / "data").iterdir() if path.is_dir()),
                             key=lambda name: 1 if name == "base" else int(name.removeprefix("batch")))
        self.directories = {1 if name == "base" else int(name.removeprefix("batch")): name for name in directories}

    def models(self):
        return self._models

    def sources(self):
        return self._sources

    def batches(self):
        return sorted(self.directories)

    def configuration(self):
        return {"fixture": self.fixture.name, "batches": self.directories,
                "source_rows_by_batch": {number: sum(self._rows(path) for path in (self.fixture / "data" / name).iterdir())
                                         for number, name in self.directories.items()}}

    def _rows(self, path):
        with duckdb.connect() as connection:
            reader = "read_parquet" if path.suffix == ".parquet" else "read_csv"
            options = "" if path.suffix == ".parquet" else ", header=true, all_varchar=true, escape='\\', quote='\"'"
            return connection.execute(f"SELECT count(*) FROM {reader}({quote_literal(path)}{options})").fetchone()[0]

    def connect(self, directory):
        connection = duckdb.connect(str(Path(directory) / f"{self.catalog}.duckdb"))
        for schema in sorted(self.schemas):
            connection.execute(f"CREATE SCHEMA IF NOT EXISTS {quote_identifier(schema)}")
        return connection

    def _relation(self, table):
        source = next(source for source in self._sources if source.name == table)
        return source.relation

    def advance(self, connection, number):
        directory = self.fixture / "data" / self.directories[number]
        for path in sorted(directory.iterdir()):
            table = path.stem
            if table not in {source.name for source in self._sources}:
                continue
            columns = spark_columns((self.fixture / "schemas" / f"{table}.ddl").read_text().strip())
            relation = self._relation(table)
            if number == 1:
                connection.execute(f"CREATE OR REPLACE TABLE {relation} ("
                                   + ", ".join(f"{quote_identifier(name)} {kind}" for name, kind in columns) + ")")
            if path.suffix == ".parquet":
                connection.execute(f"INSERT INTO {relation} SELECT * FROM read_parquet({quote_literal(path)})")
                continue

            def cast(name, kind):
                column = quote_identifier(name)
                if kind == "TIMESTAMP":
                    return f"CAST(replace(replace({column}, 'T', ' '), 'Z', '') AS TIMESTAMP)"
                if kind.startswith("STRUCT"):
                    return f"json_transform(CAST({column} AS JSON), json_structure(NULL::{kind}))"
                return f"CAST({column} AS {kind})"
            varchar = ", ".join(f"{quote_literal(name)}: 'VARCHAR'" for name, _ in columns)
            connection.execute(f"INSERT INTO {relation} SELECT {', '.join(cast(name, kind) for name, kind in columns)} "
                               f"FROM read_csv({quote_literal(path)}, header=true, columns={{{varchar}}}, nullstr='', "
                               "escape='\\', quote='\"')")

    def build(self, connection):
        for model in topological(self._models):
            connection.execute(f"CREATE OR REPLACE TABLE {model.relation} AS {self.sql[model.name]}")


def compile_tpcdi(repo, output_dir, dbt="dbt"):
    """Generate the duckdb TPC-DI dbt project from the SQL catalog and compile it offline.

    Uses the benchmark's own catalog generator and dbt compile, with a local
    DuckDB catalog named ``ducklake`` instead of the container's DuckLake."""
    repo, output_dir = Path(repo), Path(output_dir)
    if output_dir.exists():
        raise ValueError("compile output must be a new directory")
    containers = repo / "src" / "containers"
    shutil.copytree(containers / "sql_catalog", output_dir / "sql_catalog")
    shutil.copytree(containers / "dbt-server" / "dbt-projects" / "duckdb", output_dir / "dbt-server" / "dbt-projects" / "duckdb")
    (output_dir / "dbt-server" / "dbt-projects" / "duckdb" / "models").mkdir(exist_ok=True)
    subprocess.run([sys.executable, "-m", "sql_catalog", "generate", "--engine", "duckdb"], cwd=output_dir, check=True,
                   stdout=subprocess.DEVNULL)
    project = output_dir / "dbt-server" / "dbt-projects" / "duckdb"
    (project / "profiles.yml").write_text(
        "tpcdi:\n  target: duckdb\n  outputs:\n    duckdb:\n      type: duckdb\n      path: ':memory:'\n"
        "      database: ducklake\n      threads: 1\n      attach:\n"
        f"        - path: {json.dumps(str(output_dir / 'compile.duckdb'))}\n          alias: ducklake\n")
    text = (project / "dbt_project.yml").read_text()
    # DuckLake options are runtime hooks; compile does not need them.
    (project / "dbt_project.yml").write_text(re.sub(r"on-run-start:\n(  - .*\n)+", "", text))
    for command in ("deps", "compile"):
        subprocess.run([dbt, command, "--profiles-dir", str(project), "--project-dir", str(project)], check=True,
                       stdout=subprocess.DEVNULL)
    return project / "target" / "manifest.json"


def run(workload, output_dir, label="", stability_check=True, threads=None):
    output_dir = Path(output_dir)
    if output_dir.exists():
        raise ValueError("analysis output must be a new directory")
    output_dir.mkdir(parents=True)
    work = output_dir / "work"
    work.mkdir()
    connection = workload.connect(work)
    try:
        if threads:
            connection.execute(f"SET threads={int(threads)}")
        summary, models, edges = analyze(connection, workload, label, stability_check)
    finally:
        connection.close()
        shutil.rmtree(work)
    write_outputs(output_dir, summary, models, edges)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    ivm = commands.add_parser("ivm-ds", help="analyze an IVM-DS mutation plan")
    ivm.add_argument("--manifest", type=Path, required=True)
    ivm.add_argument("--cohort", choices=["all", "hot", "cold"], default="all")
    tpcdi = commands.add_parser("tpcdi", help="analyze TPC-DI dbt models over a staged fixture")
    tpcdi.add_argument("--dbt-manifest", type=Path, required=True)
    tpcdi.add_argument("--fixture", type=Path, required=True)
    for command in (ivm, tpcdi):
        command.add_argument("--output-dir", type=Path, required=True)
        command.add_argument("--label", default="")
        command.add_argument("--threads", type=int)
        command.add_argument("--no-stability-check", action="store_true")
    compiler = commands.add_parser("tpcdi-compile", help="compile the duckdb TPC-DI dbt project offline")
    compiler.add_argument("--repo", type=Path, default=HERE.parents[2])
    compiler.add_argument("--output-dir", type=Path, required=True)
    compiler.add_argument("--dbt", default=os.environ.get("DBT", "dbt"))
    args = parser.parse_args()
    if args.command == "tpcdi-compile":
        print(compile_tpcdi(args.repo, args.output_dir, args.dbt))
        return
    workload = IvmDs(args.manifest, cohort=args.cohort) if args.command == "ivm-ds" else TpcDi(args.dbt_manifest, args.fixture)
    summary = run(workload, args.output_dir, args.label, not args.no_stability_check, args.threads)
    print(json.dumps({"workload": summary["workload"], "batches": [
        {key: batch.get(key) for key in ("batch", "source_changes", "append_only_input", "models_reachable",
                                          "models_changed", "models_with_retractions", "end_to_end_amplification")}
        for batch in summary["batches"]], "output": str(args.output_dir)}, indent=2, default=str))


if __name__ == "__main__":
    main()
