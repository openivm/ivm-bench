#!/usr/bin/env bash
# Prints one JSON object describing the machine that ran the benchmark. Always exits 0 and prints {} when nothing is readable.
# Only a fixed set of facts is collected; the dashboard converter re-validates every field against an allowlist.
set -uo pipefail

cpu_model="$(awk -F: '/^model name/ {gsub(/^[ \t]+/, "", $2); print $2; exit}' /proc/cpuinfo 2>/dev/null)"
cpu_count="$(nproc 2>/dev/null)"
memory_kb="$(awk '/^MemTotal:/ {print $2; exit}' /proc/meminfo 2>/dev/null)"
os_description="$(. /etc/os-release 2>/dev/null && printf '%s' "${PRETTY_NAME:-}")"
kernel="$(uname -r 2>/dev/null)"
docker_version="$(timeout 5 docker version --format '{{.Server.Version}}' 2>/dev/null)"
imds="$(curl --silent --max-time 1 --noproxy '*' -H 'Metadata:true' \
  'http://169.254.169.254/metadata/instance/compute?api-version=2021-02-01' 2>/dev/null)"

out="$(jq -cn \
  --arg cpu_model "$cpu_model" --arg cpu_count "$cpu_count" --arg memory_kb "$memory_kb" \
  --arg os "$os_description" --arg kernel "$kernel" --arg docker "$docker_version" \
  --arg runner "${RUNNER_NAME:-}" --arg runner_os "${RUNNER_OS:-}" --arg runner_arch "${RUNNER_ARCH:-}" \
  --arg imds "$imds" '
  def present: if . == null or . == "" then null else . end;
  def text: if type == "string" then present else null end;
  ($imds | try fromjson catch {}) as $vm |
  {
    runner_name: ($runner | present), runner_os: ($runner_os | present), runner_arch: ($runner_arch | present),
    vm_size: (try ($vm.vmSize | text) catch null), vm_region: (try ($vm.location | text) catch null),
    cpu_model: ($cpu_model | present),
    cpu_logical_count: ($cpu_count | try tonumber catch null),
    host_memory_bytes: ($memory_kb | try (tonumber * 1024) catch null),
    os_description: ($os | present), kernel_release: ($kernel | present), docker_version: ($docker | present)
  } | with_entries(select(.value != null))
' 2>/dev/null)"
[ -n "$out" ] || out='{}'
printf '%s\n' "$out"
exit 0
