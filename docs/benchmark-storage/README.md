# Benchmark storage

`ivm-bench` publishes to [SF10](https://ivmbench.blob.core.windows.net/parquet-ivm-bench/_server.parquet)
and [SF100](https://ivmbench.blob.core.windows.net/parquet-ivm-bench/sf100/_server.parquet) in
`ivmbench/parquet-ivm-bench`. Readers use unsigned URLs. The [paired publisher](../PAIRED_BENCHMARK.md#publishing)
runs from `openivm-spark` with **that repository's** separate `parquet-openivm-spark` grant.
Never give either repository the other's SAS or a storage account key.

Each publisher needs a **container service SAS** (`sr=c`), HTTPS only (`spr=https`), with exactly
`sp=rwdl`: read blobs and ETags, write snapshots, delete expired blobs and list history. `w` includes
creation. A container SAS covers every blob in its container, not just one prefix. It cannot manage CORS.
Use a one-year expiry and schedule renewal before it. Do not use `--as-user`: user delegation keys last
at most seven days. See [Azure service SAS permissions](https://learn.microsoft.com/rest/api/storageservices/create-service-sas#specify-permissions).

## Renew the Bench grant

On a trusted maintainer machine, sign in with `az login` and select the subscription containing `ivmbench`.
Only the maintainer needs `Microsoft.Storage/storageAccounts/listKeys/action`. Azure CLI uses it to sign
the SAS without printing or saving the account key. Do not use a CI runner, shell tracing or debug logs.

1. Update the authoritative private **local** `.env` first. Run this Bash/GNU example in its directory
   outside Git, with an existing, reviewed LF file. It preserves unrelated settings. Keep the full URL
   single-quoted: Bash sources this file, Node reads it with `--env-file`, and `&` must not split commands.
   Do not decode or re-encode the query.

   ```bash
   (
     set +x
     set -euo pipefail
     umask 077
     [[ -s .env && -f .env && ! -L .env ]]
     unset AZURE_STORAGE_KEY AZURE_STORAGE_CONNECTION_STRING AZURE_STORAGE_SAS_TOKEN AZURE_STORAGE_SERVICE_ENDPOINT
     container=parquet-ivm-bench
     expiry=$(date -u -d '1 year' +%Y-%m-%dT%H:%MZ)
     grant=$(az storage container generate-sas --account-name ivmbench --name "$container" \
       --auth-mode key --https-only --permissions rwdl --expiry "$expiry" --only-show-errors -o tsv)
     [[ -n "$grant" ]]
     tmp=$(mktemp .env.XXXXXXXX)
     trap 'rm -f -- "$tmp"' EXIT
     sed -E '/^[[:space:]]*(export[[:space:]]+)?BENCHMARK_STORAGE_(ACCOUNT_(NAME|CONTAINER_PARQUET_PUBLIC|KEY)|CONTAINER_SAS_URL)[[:space:]]*=/d' .env > "$tmp"
     printf '\nBENCHMARK_STORAGE_ACCOUNT_NAME=ivmbench\nBENCHMARK_STORAGE_ACCOUNT_CONTAINER_PARQUET_PUBLIC=%s\n' "$container" >> "$tmp"
     printf "BENCHMARK_STORAGE_CONTAINER_SAS_URL='https://ivmbench.blob.core.windows.net/%s?%s'\n" "$container" "$grant" >> "$tmp"
     mv -- "$tmp" .env
   )
   ```

2. Verify the account, container, permissions and expiry privately. After old writers drain, replace
   **only** `openivm/ivm-bench`'s `BASE64_ENV` with the complete file. Base64 is not encryption.

   ```bash
   (
     set +x
     set -euo pipefail
     [[ -s .env ]]
     payload=$(base64 -w0 .env)
     printf '%s' "$payload" | gh secret set BASE64_ENV --repo openivm/ivm-bench
   )
   ```

3. Check the secret's update time and the next trusted publish. Verify both public aggregates still
   support anonymous HEAD and ranged GET. Replacing a secret does **not** revoke an old SAS; if exposed,
   involve the account owner to coordinate signing-key rotation across all dependent services.

For the one-time move from `parquet`, seed the destination with the same blob names, content and headers.
Drain old writers and reconcile the final delta (including retention deletes) **before** switching local
and CI settings. Verify hashes at the root and under `sf100/`; never merge the histories or dual-write.

Keep the old `parquet` container intact through reader verification. After the
[openivm/openivm-site#11](https://github.com/openivm/openivm-site/pull/11) reader change is merged and
deployed, open the [live dashboard](https://openivm.org/benchmark/) without data-source overrides.
Select SF10 and SF100. For each scale, confirm in the browser's Network panel that it reads the new
aggregate linked above and that the dashboard shows the first commit published there after cutover.

## CORS

Only a maintainer configures Blob service CORS. Supply `AZURE_STORAGE_KEY` for `ivmbench` through a
private, short-lived process environment and run `bash tools/dashboard-storage.sh cors` with Azure CLI
and `jq`. Never store this key in `.env` or `BASE64_ENV`. The helper adds site and loopback origins
without clearing unrelated rules. Do not broaden publisher access for this task.
