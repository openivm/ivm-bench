#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# paired-benchmark.sh — measures one main and one PR commit of openivm-spark on
# the same machine and writes a single paired Parquet snapshot.
#
#   bash src/.scripts/paired-benchmark.sh [run]   build, measure, convert
#   bash src/.scripts/paired-benchmark.sh cleanup remove this attempt's Docker resources and mutable data
#
# The host needs bash, Docker, curl, git, jq and flock (util-linux) only. Everything else runs in containers.
#
# REQUIRED (run):
#   PAIRED_MAIN_SHA, PAIRED_PR_SHA   40-hex openivm-spark commits to compare
# REQUIRED (run and cleanup):
#   PAIRED_RUN_ID, PAIRED_RUN_ATTEMPT   decimal $GITHUB_RUN_ID and $GITHUB_RUN_ATTEMPT
# OPTIONAL:
#   PAIRED_SOURCE_REPO      owner/repo of the compared sources (default openivm/openivm-spark)
#   PAIRED_BENCHMARK_REPO   owner/repo recorded for this harness (default: parsed from the git remote)
#   PAIRED_PR_NUMBER / PAIRED_PR_TITLE / PAIRED_PR_BRANCH / PAIRED_MAIN_BRANCH
#   PAIRED_WORKFLOW_NAME / PAIRED_WORKFLOW_JOB / PAIRED_JOB_URL / PAIRED_RUNNER_LABELS (comma list)
#   PAIRED_RENDERER_SHA     renderer revision chosen before measurement, recorded as-is
#   PAIRED_OUTPUT_DIR       output directory, absolute or relative to the checkout (default mount/paired/<run>.<attempt>).
#                           It must not be mount/ or contain it, and inside mount/ only a directory below
#                           mount/paired/ (never this attempt's work/) is accepted, because everything else
#                           in mount/ is deleted as mutable data.
#   PAIRED_SCALE_FACTOR     100 (qualification runs may use a smaller scale factor)
#   PAIRED_VALIDATION       disabled (default) or digest. digest checks every materialized view against a
#                           recompute after each OpenIVM batch, outside the timed window; for qualification
#                           at a small scale factor. Real SF100 measurements keep the default.
#   DBT_THREADS             dbt model concurrency for the Spark and OpenIVM legs, a positive integer up to 999
#                           (default 4). The value is recorded as engine_config_json.dbt_threads.
#   PAIRED_BATCHES          1,2,3 (default) or 1,2 to skip batch 3 on the warm-up and both measured legs. Datagen
#                           still stages all three batches. The executed set is recorded as
#                           engine_config_json.batches and the manifest's batches; E2E sums only those batches.
#
# Output directory:
#   <PAIRED_PR_SHA>.parquet, paired-manifest.json (only after both measured legs completed)
#   paired-result.json      always written: {schema, status, failure_stage, comparison_id}
# Exit code 0 means both measured legs completed and the Parquet was written. Performance
# differences never change the exit code. Exit code 2 is a rejected invocation and 75 means another
# paired attempt is running on this machine; both leave the output directory and mount/ untouched.
#
# Ownership: mount/.paired-owner names the attempt that owns the mutable mount/ data and its Docker
# resources, and the owner holds an exclusive flock on mount/paired/.lock for as long as it runs. A run
# that cannot take the lock exits 75; a run that takes it knows any marker left behind belongs to a
# finished process and reclaims it. cleanup waits for the lock, is idempotent, touches only the attempt
# named by the marker, never removes the output directory and never prunes the Docker daemon.
# ---------------------------------------------------------------------------
set -euo pipefail

usage() {
  echo 'Usage: paired-benchmark.sh [run|cleanup]' >&2
  exit 2
}
command="${1:-run}"
[[ $# -le 1 && ( "$command" == run || "$command" == cleanup ) ]] || usage

cd "$(cd "$(dirname "${BASH_SOURCE[0]}")" && git rev-parse --show-toplevel)"
repo_root="$(pwd)"

: "${PAIRED_RUN_ID:?PAIRED_RUN_ID is required}"
: "${PAIRED_RUN_ATTEMPT:?PAIRED_RUN_ATTEMPT is required}"
if [[ ! "$PAIRED_RUN_ID" =~ ^[0-9]{1,20}$ || ! "$PAIRED_RUN_ATTEMPT" =~ ^([1-9][0-9]{0,2}|1000)$ ]]; then
  echo 'ERROR: PAIRED_RUN_ID and PAIRED_RUN_ATTEMPT must be decimal numbers.' >&2
  exit 2
fi
tag="$PAIRED_RUN_ID.$PAIRED_RUN_ATTEMPT"
mount_dir="$repo_root/mount"
marker="$mount_dir/.paired-owner"
paired_dir="$mount_dir/paired/$tag"
work_dir="$paired_dir/work"
output_dir="${PAIRED_OUTPUT_DIR:-$paired_dir}"
[[ "$output_dir" == /* ]] || output_dir="$repo_root/$output_dir"
lock_file="$mount_dir/paired/.lock"
compose_file=docker/docker-compose.benchmark-server.yml
tools_image=node:22-bookworm

# The lock outlives every cleanup of mount/ (paired/ is preserved) and is released by the kernel when the
# holder exits, however it exits. It is held on file descriptor 9 by the running attempt.
acquire_lock() {
  local wait_s="$1"
  if ! command -v flock >/dev/null 2>&1; then
    echo 'ERROR: flock (util-linux) is required on the host.' >&2
    return 2
  fi
  if ! mkdir -p "$mount_dir/paired" 2>/dev/null || ! { exec 9>>"$lock_file"; } 2>/dev/null; then
    echo "ERROR: $lock_file cannot be opened for writing." >&2
    return 2
  fi
  if (( wait_s > 0 )); then
    flock -w "$wait_s" 9 || return 75
  else
    flock -n 9 || return 75
  fi
}

# Everything in mount/ except the preserved directories is deleted as mutable data, and an attempt's
# work/ directory is deleted by its cleanup, so results must be written elsewhere.
validate_output_dir() {
  local resolved mount_real
  resolved="$(realpath -m -- "$output_dir")" && mount_real="$(realpath -m -- "$mount_dir")" || return 1
  resolved="${resolved%/}/"
  mount_real="${mount_real%/}/"
  if [[ "$mount_real" == "$resolved"* ]]; then
    echo "ERROR: PAIRED_OUTPUT_DIR $output_dir is mount/ or contains it, and cleanup deletes mount/." >&2
    return 1
  fi
  if [[ "$resolved" == "$mount_real"* ]]; then
    if [[ "$resolved" != "${mount_real}paired/"?* || "$resolved" == "${mount_real}paired/"*"/work/"* ]]; then
      echo "ERROR: PAIRED_OUTPUT_DIR $output_dir is inside mount/, where cleanup deletes it; use a directory outside mount/ or below mount/paired/ (not a work/ directory)." >&2
      return 1
    fi
  fi
  # Everything after this validation uses the resolved path, so a symlink that resets of mount/ remove
  # cannot be what the output bind mount follows.
  output_dir="${resolved%/}"
}

# mount/ is bind-mounted and emptied by cleanup, so it must be the checkout's own directory and not a
# link to somewhere else.
validate_mount_root() {
  local repo_real mount_real
  repo_real="$(realpath -m -- "$repo_root")" && mount_real="$(realpath -m -- "$mount_dir")" || return 1
  if [[ "$mount_real" != "${repo_real%/}/mount" ]]; then
    echo "ERROR: $mount_dir resolves to $mount_real instead of the checkout's mount/ directory; it is neither used nor cleaned." >&2
    return 1
  fi
}

# Mutable data written by containers is owned by root or nobody, so it is removed from inside a container.
remove_mutable_data() {
  local owned_tag="$1"
  validate_mount_root || return 1
  [[ -d "$mount_dir" ]] || return 0
  docker run --rm --entrypoint sh -v "$mount_dir:/mount" "$tools_image" -c '
    cd /mount || exit 0
    for entry in * .[!.]* ..?*; do
      case "$entry" in benchmark-state|oat-state|paired|.paired-owner) continue ;; esac
      [ -e "$entry" ] || [ -L "$entry" ] || continue
      rm -rf -- "$entry"
    done
    rm -rf -- "paired/$1/work"
  ' sh "$owned_tag"
}

remove_builder_images() {
  local owned_tag="$1" image
  [[ -f "$mount_dir/paired/$owned_tag/work/owned-images.txt" ]] || return 0
  while IFS= read -r image; do
    [[ "$image" =~ ^spark-openivm-build-[a-z0-9-]+:[a-z0-9._-]+$ ]] || continue
    docker rmi "$image" >/dev/null 2>&1 || true
  done < "$mount_dir/paired/$owned_tag/work/owned-images.txt"
}

release_owner() {
  local owned_run="$1" owned_attempt="$2" ivm_run="$3" status=0
  echo "=== Releasing paired attempt $owned_run.$owned_attempt ==="
  if [[ "$ivm_run" =~ ^[0-9a-f]{32}$ ]]; then
    bash tools/scripts/cleanup-benchmark-run.sh "$ivm_run" || status=1
  fi
  remove_builder_images "$owned_run.$owned_attempt"
  remove_mutable_data "$owned_run.$owned_attempt" || status=1
  return "$status"
}

cleanup_attempt() {
  [[ -f "$marker" ]] || return 0
  local owner_run owner_attempt owner_ivm
  owner_run="$(jq -r '.run // empty' "$marker" 2>/dev/null || true)"
  owner_attempt="$(jq -r '.attempt // empty' "$marker" 2>/dev/null || true)"
  owner_ivm="$(jq -r '.ivm_bench_run_id // empty' "$marker" 2>/dev/null || true)"
  if [[ "$owner_run.$owner_attempt" != "$tag" ]]; then
    echo "Nothing to clean: mount/ is not owned by attempt $tag."
    return 0
  fi
  release_owner "$owner_run" "$owner_attempt" "$owner_ivm" && rm -f "$marker"
}

marker_is_ours() {
  [[ -f "$marker" && "$(jq -r '"\(.run // "").\(.attempt // "")"' "$marker" 2>/dev/null || true)" == "$tag" ]]
}

if [[ "$command" == cleanup ]]; then
  validate_mount_root || exit 2
  # Cleanup only ever acts while it holds the lock: the marker is read and released under it, so an
  # attempt cannot claim the marker between the check and the release. A holder that does not own the
  # marker is someone else's live run and nothing here belongs to this attempt.
  lock_status=0
  acquire_lock 0 || lock_status=$?
  if (( lock_status == 75 )) && marker_is_ours; then
    lock_status=0
    acquire_lock 120 || lock_status=$?
  fi
  if (( lock_status == 75 )); then
    if marker_is_ours; then
      echo "ERROR: a paired attempt still holds $lock_file; refusing to clean up under a live run." >&2
      exit 1
    fi
    echo "Nothing to clean: another paired attempt holds $lock_file and mount/ is not owned by attempt $tag."
    exit 0
  elif (( lock_status != 0 )); then
    exit 1
  fi
  cleanup_attempt
  exit
fi

: "${PAIRED_MAIN_SHA:?PAIRED_MAIN_SHA is required}"
: "${PAIRED_PR_SHA:?PAIRED_PR_SHA is required}"
source_repo="${PAIRED_SOURCE_REPO:-openivm/openivm-spark}"
scale_factor="${PAIRED_SCALE_FACTOR:-100}"
sha_pattern='^[0-9a-f]{40}$'
if [[ ! "$PAIRED_MAIN_SHA" =~ $sha_pattern || ! "$PAIRED_PR_SHA" =~ $sha_pattern \
   || ! "$source_repo" =~ ^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$ || ! "$scale_factor" =~ ^[1-9][0-9]{0,3}$ \
   || ( -n "${PAIRED_RENDERER_SHA:-}" && ! "${PAIRED_RENDERER_SHA:-}" =~ $sha_pattern ) \
   || ( -n "${PAIRED_PR_NUMBER:-}" && ! "${PAIRED_PR_NUMBER:-}" =~ ^[0-9]{1,9}$ ) \
   || ! "${PAIRED_VALIDATION:-disabled}" =~ ^(disabled|digest)$ \
   || ( "${PAIRED_VALIDATION:-disabled}" == digest && "$scale_factor" == 100 ) \
   || ! "${DBT_THREADS:-4}" =~ ^[1-9][0-9]{0,2}$ \
   || ! "${PAIRED_BATCHES:-1,2,3}" =~ ^(1,2,3|1,2)$ ]]; then
  echo 'ERROR: A commit, repository, scale factor, PR number, validation mode (digest is qualification-only and not allowed at SF100), DBT_THREADS (1-999) or PAIRED_BATCHES (1,2,3 or 1,2) is not valid.' >&2
  exit 2
fi
validate_mount_root || exit 2
validate_output_dir || exit 2

current_stage=build
result_state=none
ivm_bench_run_id="$(tr -d '-' < /proc/sys/kernel/random/uuid)"
server_project="ivm-$ivm_bench_run_id"

write_result() {
  local status="$1" stage="${2:-}"
  mkdir -p "$output_dir"
  jq -n --arg status "$status" --arg stage "$stage" --arg id "$tag" '
    {schema: "ivmbench.paired-result/1", status: $status,
     failure_stage: (if $stage == "" then null else $stage end), comparison_id: $id}
  ' > "$output_dir/paired-result.json.tmp"
  mv "$output_dir/paired-result.json.tmp" "$output_dir/paired-result.json"
  result_state="$status"
}

fail() {
  local stage="$1"
  echo "ERROR: paired benchmark failed during $stage: $2" >&2
  write_result failed "$stage"
  exit 1
}

finish() {
  local status=$?
  trap - EXIT INT TERM
  set +e
  if [[ "$status" -ne 0 ]]; then
    # An interrupted run must not leave a snapshot that looks publishable next to a failed result.
    rm -f "$output_dir/$PAIRED_PR_SHA.parquet" "$output_dir/paired-manifest.json"
    if [[ "$result_state" != failed ]]; then
      [[ "$current_stage" == convert || ! -f "$work_dir/server-result.json" ]] || current_stage="$(server_failure_stage)"
      write_result failed "$current_stage"
    fi
  fi
  if ! cleanup_attempt && [[ "$status" -eq 0 ]]; then
    status=1
  fi
  exit "$status"
}

claim_mount() {
  # The caller holds the lock, so a marker that is still here belongs to a process that has exited.
  if [[ -f "$marker" ]]; then
    local stale_run stale_attempt stale_ivm
    stale_run="$(jq -r '.run // empty' "$marker" 2>/dev/null || true)"
    stale_attempt="$(jq -r '.attempt // empty' "$marker" 2>/dev/null || true)"
    stale_ivm="$(jq -r '.ivm_bench_run_id // empty' "$marker" 2>/dev/null || true)"
    if [[ "$stale_run" =~ ^[0-9]{1,20}$ && "$stale_attempt" =~ ^[0-9]{1,4}$ ]]; then
      echo "=== Reclaiming leftovers of paired attempt $stale_run.$stale_attempt ==="
      # Its marker is the only record of that attempt's Docker run, so it stays until the release succeeds.
      release_owner "$stale_run" "$stale_attempt" "$stale_ivm" || return 1
    fi
    rm -f "$marker"
  fi
  mkdir -p "$mount_dir"
  jq -n --arg run "$PAIRED_RUN_ID" --argjson attempt "$PAIRED_RUN_ATTEMPT" --arg ivm "$ivm_bench_run_id" \
    '{run: $run, attempt: $attempt, ivm_bench_run_id: $ivm}' > "$marker"
}

fetch_source() {
  local role="$1" sha="$2" dir="$work_dir/src/$1"
  mkdir -p "$dir"
  git -C "$dir" init -q
  git -C "$dir" remote add origin "https://github.com/$source_repo.git"
  if ! git -C "$dir" fetch -q --depth 1 origin "$sha"; then
    [[ "$role" == pr && -n "${PAIRED_PR_NUMBER:-}" ]] || return 1
    git -C "$dir" fetch -q --depth 1 origin "+refs/pull/$PAIRED_PR_NUMBER/head:refs/remotes/origin/pr" || return 1
  fi
  git -C "$dir" -c advice.detachedHead=false checkout -q --detach "$sha" || return 1
  [[ "$(git -C "$dir" rev-parse HEAD)" == "$sha" ]]
}

role_metadata() {
  local role="$1" sha="$2" dir="$work_dir/src/$1" login auth=()
  [[ -z "${GH_TOKEN:-}" ]] || auth=(-H "Authorization: Bearer $GH_TOKEN")
  login="$(curl -fsS --max-time 20 "${auth[@]}" -H 'Accept: application/vnd.github+json' \
    "https://api.github.com/repos/$source_repo/commits/$sha" 2>/dev/null | jq -r '.author.login // empty' 2>/dev/null || true)"
  jq -n \
    --arg sha "$sha" --arg branch "$3" --arg number "$4" --arg title "$5" --arg dir "$dir" --arg author "$login" \
    --arg committed_at "$(date -u -d "$(git -C "$dir" show -s --format=%cI "$sha")" +%Y-%m-%dT%H:%M:%SZ)" \
    --arg subject "$(git -C "$dir" show -s --format=%s "$sha")" '
    {commit_sha: $sha, source_dir: $dir, branch: (if $branch == "" then null else $branch end),
     pr_number: (if $number == "" then null else ($number | tonumber) end),
     pr_title: (if $title == "" then null else $title end),
     committed_at: $committed_at, subject: $subject, author: (if $author == "" then null else $author end)}'
}

benchmark_repo() {
  if [[ -n "${PAIRED_BENCHMARK_REPO:-}" ]]; then
    printf '%s' "$PAIRED_BENCHMARK_REPO"
    return
  fi
  local remote
  remote="$(git config --get remote.origin.url 2>/dev/null || true)"
  if [[ "$remote" =~ github\.com[:/]([A-Za-z0-9._-]+/[A-Za-z0-9._-]+)$ ]]; then
    printf '%s' "${BASH_REMATCH[1]%.git}"
  fi
}

write_plan() {
  local benchmark_commit bench_repo main_meta pr_meta labels
  benchmark_commit="$(git rev-parse --verify HEAD)"
  bench_repo="$(benchmark_repo)"
  main_meta="$(role_metadata main "$PAIRED_MAIN_SHA" "${PAIRED_MAIN_BRANCH:-main}" "" "")"
  pr_meta="$(role_metadata pr "$PAIRED_PR_SHA" "${PAIRED_PR_BRANCH:-}" "${PAIRED_PR_NUMBER:-}" "${PAIRED_PR_TITLE:-}")"
  jq -n \
    --arg run_id "$PAIRED_RUN_ID" --argjson attempt "$PAIRED_RUN_ATTEMPT" --arg output "$output_dir" --arg work "$work_dir" \
    --argjson scale "$scale_factor" --arg source_repo "$source_repo" \
    --arg bench_repo "$bench_repo" --arg bench_sha "$benchmark_commit" \
    --arg workflow "${PAIRED_WORKFLOW_NAME:-${GITHUB_WORKFLOW:-}}" --arg job "${PAIRED_WORKFLOW_JOB:-${GITHUB_JOB:-}}" \
    --arg job_url "${PAIRED_JOB_URL:-}" \
    --arg run_url "${GITHUB_SERVER_URL:-https://github.com}/${GITHUB_REPOSITORY:-$source_repo}/actions/runs/$PAIRED_RUN_ID" \
    --arg labels "${PAIRED_RUNNER_LABELS:-}" --arg runner_name "${RUNNER_NAME:-}" \
    --arg runner_os "${RUNNER_OS:-}" --arg runner_arch "${RUNNER_ARCH:-}" \
    --arg renderer "${PAIRED_RENDERER_SHA:-}" --arg validation "${PAIRED_VALIDATION:-disabled}" \
    --argjson threads "${DBT_THREADS:-4}" --argjson batches "[${PAIRED_BATCHES:-1,2,3}]" \
    --argjson host "$(tools/scripts/host-metadata.sh)" --argjson main "$main_meta" --argjson pr "$pr_meta" '
    def present: if . == "" then null else . end;
    {schema: "ivmbench.paired-plan/1", run_id: $run_id, run_attempt: $attempt, scale_factor: $scale,
     output_dir: $output, work_dir: $work, source_repo: $source_repo,
     benchmark: {repo: ($bench_repo | present), commit_sha: $bench_sha},
     workflow: {name: ($workflow | present), job: ($job | present), job_url: ($job_url | present), run_url: $run_url},
     runner: {name: ($runner_name | present), os: ($runner_os | present), arch: ($runner_arch | present),
              labels: ($labels | split(",") | map(select(length > 0)))},
     validation_mode: $validation, dbt_threads: $threads, batches: $batches,
     host: $host, renderer_commit_sha: ($renderer | present), roles: {main: $main, pr: $pr}}
  ' > "$work_dir/plan.json"
}

detect_ec2_ubuntu_mirror() {
  local token region
  token="$(curl -fsS -m 1 -X PUT -H "X-aws-ec2-metadata-token-ttl-seconds: 60" \
    "http://169.254.169.254/latest/api/token" 2>/dev/null || true)"
  [[ -n "$token" ]] || return 1
  region="$(curl -fsS -m 1 -H "X-aws-ec2-metadata-token: $token" \
    "http://169.254.169.254/latest/meta-data/placement/region" 2>/dev/null || true)"
  [[ -n "$region" ]] || return 1
  printf 'http://%s.ec2.archive.ubuntu.com/ubuntu\n' "$region"
}

server_state() {
  jq -r '.status // "unknown"' "$work_dir/server-result.json" 2>/dev/null || echo unknown
}

server_failure_stage() {
  local stage
  stage="$(jq -r '.failure_stage // .stage // empty' "$work_dir/server-result.json" 2>/dev/null || true)"
  case "$stage" in
    build|inputs|warmup|main|pr|verify) printf '%s' "$stage" ;;
    *) printf 'build' ;;
  esac
}

stream_progress() {
  local server_url="$1" line payload
  while IFS= read -r line; do
    case "$line" in
      data:\ *)
        payload="${line#data: }"
        [[ "$payload" == completed || "$payload" == failed ]] || echo "$payload"
        ;;
    esac
  done < <(curl -sSfN "$server_url/benchmark/stream" || true)
}

await_server() {
  local server_url="$1" state unhealthy=0 unknown=0
  state="$(server_state)"
  while [[ "$state" == running || "$state" == unknown ]]; do
    if curl -sf "$server_url/health" >/dev/null 2>&1; then unhealthy=0; else unhealthy=$((unhealthy + 1)); fi
    [[ "$state" != unknown ]] || unknown=$((unknown + 1))
    (( unhealthy < 6 && unknown < 6 )) || break
    sleep 10
    state="$(server_state)"
  done
  printf '%s' "$state"
}

run_paired() {
  # Refuse before anything is written or any exit trap exists: finish() would clean up the live attempt.
  local lock_status=0
  acquire_lock 0 || lock_status=$?
  if (( lock_status == 75 )); then
    echo "ERROR: another paired benchmark attempt is running on this machine ($lock_file is held)." >&2
  fi
  (( lock_status == 0 )) || exit "$lock_status"

  trap finish EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM

  # A snapshot left by an earlier attempt in a reused output directory must never sit beside this attempt's
  # result, including a preflight failure.
  mkdir -p "$output_dir"
  rm -f "$output_dir/$PAIRED_PR_SHA.parquet" "$output_dir/paired-manifest.json" "$output_dir/paired-result.json"

  if [[ -n "$(git status --porcelain)" ]]; then
    fail build 'the benchmark checkout has uncommitted changes, so its commit would not identify the harness.'
  fi
  [[ -n "$(benchmark_repo)" ]] || fail build 'the benchmark repository is unknown; set PAIRED_BENCHMARK_REPO.'
  claim_mount || fail build 'the leftovers of an earlier paired attempt could not be released; its owner marker was kept for a retry.'
  mkdir -p "$work_dir/src"

  echo "=== Fetching $source_repo sources ==="
  fetch_source main "$PAIRED_MAIN_SHA" || fail build 'the main commit could not be fetched.'
  fetch_source pr "$PAIRED_PR_SHA" || fail build 'the PR commit could not be fetched.'
  write_plan || fail build 'the benchmark plan could not be written.'

  export REPO_HOST_PATH="$repo_root" IVM_BENCH_RUN_ID="$ivm_bench_run_id"
  export BENCHMARK_PAIRED_PLAN_FILE="$work_dir/plan.json" SCALE_FACTOR="$scale_factor"
  export ENGINES=spark,spark-openivm SCHEDULE=serial PARALLEL=0 BENCHMARK_SERVER_HOST_PORT="${BENCHMARK_SERVER_HOST_PORT:-0}"
  if [[ -z "${OPENIVM_UBUNTU_MIRROR:-}" ]]; then
    OPENIVM_UBUNTU_MIRROR="$(detect_ec2_ubuntu_mirror || true)"
  fi
  export OPENIVM_UBUNTU_MIRROR

  echo "=== Starting benchmark-server ==="
  docker compose -f "$compose_file" -p "$server_project" up -d --build || fail build 'the benchmark server did not start.'
  local bindings server_host server_port server_url
  if ! bindings="$(docker compose -f "$compose_file" -p "$server_project" port benchmark-server 9000)" ||
     [[ ! "${bindings%%$'\n'*}" =~ ^([^[:space:]]+):([1-9][0-9]{0,4})$ ]] || (( BASH_REMATCH[2] > 65535 )); then
    fail build 'the benchmark server port could not be resolved.'
  fi
  server_host="${BASH_REMATCH[1]}"
  server_port="${BASH_REMATCH[2]}"
  case "$server_host" in
    0.0.0.0) server_host=127.0.0.1 ;;
    '::'|'[::]') server_host='[::1]' ;;
  esac
  server_url="http://${server_host}:${server_port}"

  local healthy=0 attempt
  for attempt in $(seq 1 60); do
    if curl -sf "$server_url/health" >/dev/null 2>&1; then healthy=1; break; fi
    echo "  waiting for benchmark-server... ($attempt/60)"
    sleep 5
  done
  [[ "$healthy" == 1 ]] || fail build 'the benchmark server did not become healthy.'

  echo "=== benchmark-server is healthy — streaming progress ==="
  stream_progress "$server_url"
  local state
  state="$(await_server "$server_url")"
  if [[ "$state" != completed ]]; then
    current_stage="$(server_failure_stage)"
    fail "$current_stage" 'a benchmark leg did not complete.'
  fi

  current_stage=convert
  echo "=== Converting the paired results ==="
  local user=(--user "$(id -u):$(id -g)" -e HOME=/tmp)
  docker run --rm "${user[@]}" -v "$repo_root/tools:/workspace" -w /workspace "$tools_image" \
    npm ci --no-audit --no-fund >/dev/null || fail convert 'the converter dependencies could not be installed.'
  docker run --rm "${user[@]}" -v "$repo_root:/repo:ro" -v "$work_dir:/work:ro" -v "$output_dir:/out" -w /repo "$tools_image" \
    node --disable-warning=ExperimentalWarning tools/dashboard-paired-convert.mjs /work /out \
    || { rm -f "$output_dir/$PAIRED_PR_SHA.parquet" "$output_dir/paired-manifest.json"; fail convert 'the results did not pass validation.'; }
  [[ -f "$output_dir/$PAIRED_PR_SHA.parquet" && -f "$output_dir/paired-manifest.json" ]] \
    || fail convert 'the converter did not write the snapshot.'

  write_result completed
  if [[ "$output_dir" == "$(realpath -m -- "$paired_dir")" ]]; then
    ln -sfn "$tag" "$mount_dir/paired/latest"
  fi
  echo "=== Paired benchmark finished: $output_dir/$PAIRED_PR_SHA.parquet ==="
}

run_paired
