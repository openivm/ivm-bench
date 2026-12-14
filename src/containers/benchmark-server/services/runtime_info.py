"""Observed per-engine runtime facts for the dashboard: the built images and, for OpenIVM, the native bundle."""

import json
import logging
import os
import subprocess
from typing import Any, Dict, List, Optional

from services import paired

logger = logging.getLogger(__name__)

SCHEMA = "ivmbench.engine-runtime/1"

# Image labels set by the Spark Dockerfiles -> the engine version component they record.
_LABEL_VERSIONS = {
    "org.openivm.spark.version": "spark",
    "org.openivm.scala.version": "scala",
    "org.openivm.java.version": "java",
    "org.openivm.delta.version": "delta",
    "org.openivm.livy.commit": "livy",
}


def image_versions(image_ids: List[str]) -> Dict[str, str]:
    """Versions recorded as labels on the built images; a component stays absent unless an image states it."""
    result = subprocess.run(
        ["docker", "image", "inspect", "--format", "{{json .Config.Labels}}", *image_ids],
        capture_output=True, text=True, timeout=60,
    )
    if result.returncode:
        raise RuntimeError(f"Cannot inspect built images: {result.stderr[-500:]}")
    versions: Dict[str, str] = {}
    for line in result.stdout.splitlines():
        labels = json.loads(line) if line.strip() else None
        for label, component in _LABEL_VERSIONS.items():
            value = (labels or {}).get(label)
            if value:
                versions.setdefault(component, value)
    return versions


def collect(engine: str, image_ids: List[str], bin_dir: Optional[str]) -> Dict[str, Any]:
    hashes = {"runtime_image": paired.image_identity(image_ids)}
    if bin_dir and engine == paired.ENGINE:
        hashes.update(paired.bundle_hashes(bin_dir))
    return {"schema": SCHEMA, "engine": engine, "versions": image_versions(image_ids), "artifact_hashes": hashes}


def write(results_dir: str, record: Dict[str, Any]) -> str:
    os.makedirs(results_dir, exist_ok=True)
    path = os.path.join(results_dir, f"runtime-{record['engine']}.json")
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(record, handle, indent=2)
    return path
