#!/usr/bin/env bash
set -euo pipefail

# Service-level CORS maintenance is never a publisher or CI operation.
: "${AZURE_STORAGE_KEY:?Supply a maintainer-only ivmbench key for CORS}"
export AZURE_STORAGE_ACCOUNT=ivmbench
unset AZURE_STORAGE_CONNECTION_STRING AZURE_STORAGE_SAS_TOKEN AZURE_STORAGE_SERVICE_ENDPOINT

case "${1:-}" in
  cors)
    origins=(https://ivmbench.z9.web.core.windows.net https://openivm.org https://www.openivm.org http://localhost:4175 http://127.0.0.1:4175)
    methods=(GET HEAD OPTIONS)
    allowed=(Range If-Match If-None-Match)
    exposed=(ETag Content-Range Content-Length Accept-Ranges Content-Type)
    join_csv() { local IFS=,; echo "$*"; }
    if az storage cors list --services b --only-show-errors -o json | jq -e \
      --arg origins "$(join_csv "${origins[@]}")" \
      --arg methods "$(join_csv "${methods[@]}")" \
      --arg allowed "$(join_csv "${allowed[@]}")" \
      --arg exposed "$(join_csv "${exposed[@]}")" \
      'def normalized: if type == "string" then split(",") else . end | map(ascii_downcase) | sort;
       any(.[]; (.allowedOrigins|normalized) == ($origins|normalized)
         and (.allowedMethods|normalized) == ($methods|normalized)
         and (.allowedHeaders|normalized) == ($allowed|normalized)
         and (.exposedHeaders|normalized) == ($exposed|normalized)
         and (.maxAgeInSeconds == 3600))' >/dev/null; then
      exit 0
    fi
    az storage cors add --services b --origins "${origins[@]}" --methods "${methods[@]}" \
      --allowed-headers "${allowed[@]}" --exposed-headers "${exposed[@]}" --max-age 3600 --only-show-errors -o none
    ;;
  *) echo "Usage: dashboard-storage.sh cors" >&2; exit 2 ;;
esac
