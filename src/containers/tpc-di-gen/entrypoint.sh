#!/bin/bash
set -euo pipefail
# Ignore SIGPIPE — stopping PDGF can trigger broken pipe on the FIFO
trap '' PIPE

DIGEN_PATH="${DIGEN_PATH:-/data/digen}"
SCALE_FACTOR="${SCALE_FACTOR:-3}"
DIGEN_DIR="${DIGEN_DIR:-/opt/digen}"
REPEATED="${REPEATED_REFRESH:-0}"
# Increase the native event horizon, not SF: Batch1 keeps its requested size.
HORIZON=2
PDGF_PROPERTIES=()
if [[ "$REPEATED" == "1" ]]; then
  HORIZON="${DIGEN_INCREMENTAL_BATCHES:-2}"
  [[ "$HORIZON" =~ ^[0-9]+$ ]] && [[ "$HORIZON" -ge 2 && "$HORIZON" -le 1200 ]] || {
    echo "ERROR: DIGEN_INCREMENTAL_BATCHES must be between 2 and 1200"; exit 1;
  }
  DIGEN_PATH="$DIGEN_PATH/horizon-$HORIZON"
  # PDGF loads an embedded byte configuration; editing the distributed XML
  # does not change it. Override the property before initialization instead.
  PDGF_PROPERTIES=(-sp NUMBER_OF_INCREMENTAL_BATCHES "$HORIZON")
fi
BATCHES=$((HORIZON + 1))
FORMAT="tpc-di-gen/v1"
SENTINEL="$DIGEN_PATH/.generation-complete"
REVISION_FILE="${TPCDI_GENERATOR_REVISION_FILE:-/opt/tpcdi-generator-revision}"
REVISION_MARKER="$DIGEN_PATH/.ivmbench-generator-revision"
LOG="$DIGEN_PATH/generator.log"
FAILURE_PATTERN='Exception in thread|pdgf\.common\.util\.xml\.XmlException'

fail() {
  echo "ERROR: $*"
  exit 1
}

audit_value() {
  local audits=("$1"/*_audit.csv)
  [[ -f "${audits[0]}" ]] || return 0
  awk -F, -v want="$2" 'FNR > 1 {
    attr = toupper($4); gsub(/[ \t\r]/, "", attr)
    if (attr == want) { value = $5; gsub(/[ \t\r]/, "", value); print value; exit }
  }' "${audits[@]}"
}

# Use the same verification for new output and cache reuse. Reconstructing the
# manifest also checks SF/horizon and rejects older manifests without hashes.
write_verified_manifest() {
  local -x LC_ALL=C
  local -A EXPECTED ROWS
  local -a BATCH_JSON=() files entries
  local b dir path total finwire rows name check attr file audited content_sha256
  [[ -f "$LOG" ]] || fail "missing PDGF completion log $LOG"
  ! grep -Eq "$FAILURE_PATTERN" "$LOG" || fail "PDGF failed (worker crash or invalid configuration); see $LOG"
  grep -q 'Data generation finished successfully' "$LOG" || fail "PDGF did not report successful completion; see $LOG"
  for ((b = 1; b <= BATCHES; b++)); do
    EXPECTED[$b]=$(grep -Eo "TotalRecords for Batch$b: [0-9]+" "$LOG" | tail -1 | grep -Eo '[0-9]+$') \
      || fail "PDGF did not report TotalRecords for Batch$b; see $LOG"
    dir="$DIGEN_PATH/Batch$b"
    [[ -d "$dir" ]] || fail "missing generated directory $dir"
    shopt -s nullglob
    files=()
    for path in "$dir"/*; do
      case "$path" in *_audit.csv) ;; *) files+=("$(basename "$path")") ;; esac
    done
    shopt -u nullglob
    [[ ${#files[@]} -gt 0 ]] || fail "no generated files in $dir"
    ROWS=()
    total=0
    finwire=0
    while read -r rows name; do
      [[ "$name" == total ]] && continue
      case "$name" in
        FINWIRE*) finwire=$((finwire + rows)) ;;
        *.xml) rows=$({ grep -o '<TPCDI:Action ' "$dir/$name" || true; } | wc -l); ROWS[$name]=$rows ;;
        *) ROWS[$name]=$rows ;;
      esac
      [[ "$name" == BatchDate.txt ]] || total=$((total + rows))
    done < <(cd "$dir" && wc -l -- "${files[@]}")
    [[ $finwire -eq 0 ]] || ROWS[FINWIRE]=$finwire
    [[ $total -eq ${EXPECTED[$b]} ]] \
      || fail "Batch$b has $total generated records, but PDGF reported ${EXPECTED[$b]}"
    for check in T_RECORDS:Trade.txt TH_RECORDS:TradeHistory.txt HH_RECORDS:HoldingHistory.txt \
        CT_RECORDS:CashTransaction.txt DM_RECORDS:DailyMarket.txt WH_RECORDS:WatchHistory.txt \
        P_RECORDS:Prospect.csv; do
      attr=${check%%:*}
      file=${check#*:}
      [[ "$file" != TradeHistory.txt || $b -eq 1 ]] || continue
      audited=$(audit_value "$dir" "$attr")
      [[ -n "$audited" && "${ROWS[$file]:-missing}" == "$audited" ]] \
        || fail "Batch$b/$file has ${ROWS[$file]:-no} rows, but its audit $attr is ${audited:-missing}"
    done
    # Hash names and contents, including audits, XML markup and empty files:
    # percentage-limited Delta row counts cannot prove raw cache integrity.
    content_sha256=$(cd "$dir" && sha256sum -- * | sha256sum | cut -d ' ' -f1) \
      || fail "could not fingerprint $dir"
    entries=()
    for name in $(printf '%s\n' "${!ROWS[@]}" | sort); do
      entries+=("\"$name\": ${ROWS[$name]}")
    done
    BATCH_JSON+=("\"$b\": {\"total_records\": ${EXPECTED[$b]}, \"content_sha256\": \"$content_sha256\", \"files\": {$(IFS=,; echo "${entries[*]}" | sed 's/,"/, "/g')}}")
  done

  {
    printf '{"format": "%s", "scale_factor": %s, "incremental_batches": %s, "workers": 1, "batches": {' \
      "$FORMAT" "$SCALE_FACTOR" "$HORIZON"
    (IFS=,; printf '%s' "${BATCH_JSON[*]}" | sed 's/},"/}, "/g')
    printf '}}\n'
  } > "$SENTINEL.tmp"
}

if [[ -f "$SENTINEL" ]]; then
  if (write_verified_manifest) && cmp -s "$SENTINEL" "$SENTINEL.tmp"; then
    rm -f "$SENTINEL.tmp"
    echo "=== DIGen: Skipping — revalidated raw files against $SENTINEL ==="
    exit 0
  fi
  echo "=== DIGen: Cache verification failed; regenerating $DIGEN_PATH ==="
fi
mkdir -p "$DIGEN_PATH"
shopt -s nullglob dotglob
STALE=()
for entry in "$DIGEN_PATH"/*; do
  # Repeated refresh caches each horizon below the shared legacy cache root.
  [[ "$REPEATED" != "1" && "$(basename "$entry")" == horizon-* ]] && continue
  STALE+=("$entry")
done
shopt -u nullglob dotglob
if [[ ${#STALE[@]} -gt 0 ]]; then
  echo "=== DIGen: Discarding ${#STALE[@]} unverified cache entries in $DIGEN_PATH ==="
  rm -rf -- "${STALE[@]}"
fi

echo "=== DIGen: Generating TPC-DI data (SF=$SCALE_FACTOR, batches=$BATCHES) ==="
# Generate to a local temp directory first, then copy to the output path.
LOCAL_GEN="${TMPDIR:-/tmp}/digen_out"
rm -rf "$LOCAL_GEN"
mkdir -p "$LOCAL_GEN"

# PDGF reads commands from stdin; closing it causes "null" command errors, so
# a named pipe keeps it open. A second pipe tees PDGF output to the log.
FIFO="${TMPDIR:-/tmp}/digen_input"
LOG_FIFO="${TMPDIR:-/tmp}/digen_log"
rm -f "$FIFO" "$LOG_FIFO"
mkfifo "$FIFO" "$LOG_FIFO"
tee "$LOG" < "$LOG_FIFO" &
TEE_PID=$!

# DIGen.jar only wraps this PDGF invocation (plus digen_report.txt). PDGF's
# default worker pool races in its sorted-output writer: it silently corrupts
# rows or kills the HouseKeeper thread and deadlocks with output truncated.
# One generation worker produces the same data without that race.
cd "$DIGEN_DIR/pdgf"
setsid java -Xmx1g -jar "$DIGEN_DIR/pdgf/pdgf.jar" \
  -workers 1 \
  "${PDGF_PROPERTIES[@]}" \
  -sf "$((SCALE_FACTOR * 1000))" -o "'$LOCAL_GEN/'" \
  -closeWhenDone -start < "$FIFO" > "$LOG_FIFO" 2>&1 &
PDGF_PID=$!

# Open FIFO for writing (keeps it open via fd 3)
exec 3>"$FIFO"
echo >&3       # Press enter for initial EULA prompt
echo YES >&3   # Agree to EULA

stop_pdgf() {
  local signal
  for signal in TERM CONT; do
    kill -"$signal" -- -"$PDGF_PID" 2>/dev/null || kill -"$signal" "$PDGF_PID" 2>/dev/null || true
  done
  for _ in $(seq 1 20); do
    kill -0 "$PDGF_PID" 2>/dev/null || break
    sleep 0.5
  done
  kill -KILL -- -"$PDGF_PID" 2>/dev/null || kill -KILL "$PDGF_PID" 2>/dev/null || true
  wait "$PDGF_PID" 2>/dev/null || true
  wait "$TEE_PID" 2>/dev/null || true
}

# Worker failures, stalled writes and the hard deadline all fail the run
# instead of accepting partial data.
DIGEN_TIMEOUT="${DIGEN_TIMEOUT:-7200}"
DIGEN_SETTLE_LIMIT="${DIGEN_SETTLE_LIMIT:-600}"
START=$(date +%s)
while kill -0 "$PDGF_PID" 2>/dev/null; do
  sleep 5
  NOW=$(date +%s)
  if grep -Eqs "$FAILURE_PATTERN" "$LOG"; then
    stop_pdgf
    fail "PDGF failed (worker crash or invalid configuration); see $LOG"
  fi
  LATEST_MOD=$(find "$LOCAL_GEN" -type f -printf '%T@\n' 2>/dev/null | sort -rn | head -1 | cut -d. -f1) || true
  AGE=$((NOW - ${LATEST_MOD:-$START}))
  if [[ $AGE -gt $DIGEN_SETTLE_LIMIT ]]; then
    kill -QUIT "$PDGF_PID" 2>/dev/null || true
    sleep 1
    stop_pdgf
    fail "PDGF made no file progress for ${AGE}s; refusing incomplete data (thread dump in $LOG)"
  fi
  if [[ $((NOW - START)) -ge $DIGEN_TIMEOUT ]]; then
    stop_pdgf
    fail "DIGen timeout after ${DIGEN_TIMEOUT}s; refusing incomplete data"
  fi
done
PDGF_EXIT=0
wait "$PDGF_PID" || PDGF_EXIT=$?
wait "$TEE_PID" || true
exec 3>&-
rm -f "$FIFO" "$LOG_FIFO"

[[ "$PDGF_EXIT" -eq 0 ]] || fail "PDGF exited with status $PDGF_EXIT; see $LOG"

echo "=== DIGen: Copying generated data to $DIGEN_PATH ==="
cp -a "$LOCAL_GEN"/. "$DIGEN_PATH"/
rm -rf "$LOCAL_GEN"

write_verified_manifest
# Written only for freshly generated output; a revalidated cache keeps whatever
# marker (or none) it already has.
GENERATOR_REVISION=$(tr -d '[:space:]' < "$REVISION_FILE")
[[ "$GENERATOR_REVISION" =~ ^[0-9a-f]{40}$ ]] || fail "invalid generator revision in $REVISION_FILE"
echo "$GENERATOR_REVISION" > "$REVISION_MARKER"
mv "$SENTINEL.tmp" "$SENTINEL"
echo "=== DIGen: Verified ${BATCHES} batches against PDGF audit counts ==="
echo "=== DIGen: Data generation complete ==="
