#!/usr/bin/env bash
# Uploads one paired-benchmark artifact to the shared parquet-openivm-spark container, or cleans expired ones.
# Credentials (BASE64_ENV or the BENCHMARK_STORAGE_ACCOUNT_* variables) are forwarded by name and never echoed.
set -euo pipefail

usage() {
  echo 'Usage: dashboard-paired-publish.sh <local-file> <blob-name> | cleanup [--days N] [--dry-run]' >&2
  exit 2
}
[[ $# -ge 1 ]] || usage
: "${PAIRED_RUN_ID:?PAIRED_RUN_ID required}"
: "${PAIRED_RUN_ATTEMPT:?PAIRED_RUN_ATTEMPT required}"

image=node:22-bookworm
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
user=(--user "$(id -u):$(id -g)" -e HOME=/tmp)
secrets=(-e BASE64_ENV -e BENCHMARK_STORAGE_ACCOUNT_NAME -e BENCHMARK_STORAGE_ACCOUNT_KEY
  -e BENCHMARK_STORAGE_ACCOUNT_CONTAINER_PARQUET_PUBLIC -e PAIRED_RUN_ID -e PAIRED_RUN_ATTEMPT)
node_cmd=(node --disable-warning=ExperimentalWarning /repo/tools/dashboard-publish.mjs)

docker run --rm "${user[@]}" -v "$repo/tools:/workspace" -w /workspace "$image" npm ci --no-audit --no-fund >/dev/null

if [[ "$1" == cleanup ]]; then
  shift
  docker run --rm "${user[@]}" "${secrets[@]}" -v "$repo:/repo:ro" -w /repo "$image" "${node_cmd[@]}" paired-cleanup "$@"
  exit
fi

[[ $# -eq 2 && -f "$1" ]] || usage
file="$(realpath "$1")"
docker run --rm "${user[@]}" "${secrets[@]}" -v "$repo:/repo:ro" -v "$(dirname "$file"):/upload:ro" -w /repo "$image" \
  "${node_cmd[@]}" paired "/upload/$(basename "$file")" "$2"
