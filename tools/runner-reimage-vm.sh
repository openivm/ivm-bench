#!/bin/bash
# Re-registers a freshly reimaged VMSS runner. tools/runner-reimage.ts runs this as root
# through an Azure managed Run Command; GH_RUNNER_TOKEN arrives as a protected parameter
# and GH_REPO_URL, RUNNER_LABELS and the RUNNER_VERSION/URL/SHA256 release as plain ones.
# Only "REPORT key=value" lines are parsed.
# Exit codes: 3 Docker failed before registration, 4 install or registration failed,
# 5 Docker failed after.
set -uo pipefail

ENV_FILE=/opt/gh-runner/runner.env
UNIT=gh-runner-bootstrap.service
MARKER=/var/lib/gh-runner/.bootstrap-complete
LOG=/var/log/gh-runner-bootstrap.log

report() { echo "REPORT $*"; }
unit_state() { systemctl show -p ActiveState --value "$1"; }

# The repository's Docker readiness check: a bounded host-network container start.
smoke() {
  local key=$1 start rc
  shift
  start=$(date +%s)
  sudo -u "$RUNNER_USER" -H timeout --kill-after=5s 30s docker run --rm "$@" ubuntu:22.04 /bin/true
  rc=$?
  report "${key}_rc=$rc ${key}_s=$(($(date +%s) - start))"
  return "$rc"
}

runner_version() {
  [[ -x $RUNNER_HOME/bin/Runner.Listener ]] && sudo -u "$RUNNER_USER" -H "$RUNNER_HOME/bin/Runner.Listener" --version 2>/dev/null | tail -n 1
}

# The scale set model pins the runner version of its last apply, and GitHub stops queuing
# jobs to runners that miss a release by 30 days, so install the current one, checksummed.
install_runner() {
  local tarball rc
  tarball=$(mktemp /tmp/actions-runner.XXXXXX) || return 1
  if ! timeout 600 curl -fsSL --retry 3 -o "$tarball" "$RUNNER_URL" ||
    ! echo "$RUNNER_SHA256  $tarball" | sha256sum -c --status; then
    rm -f "$tarball"
    return 1
  fi
  systemctl stop 'actions.runner.*' 2>/dev/null
  rm -rf "$RUNNER_HOME"/bin "$RUNNER_HOME"/bin.* "$RUNNER_HOME"/externals "$RUNNER_HOME"/externals.*
  mkdir -p "$RUNNER_HOME"
  tar -xzf "$tarball" -C "$RUNNER_HOME"
  rc=$?
  rm -f "$tarball"
  chown -R "$RUNNER_USER:$RUNNER_USER" "$RUNNER_HOME"
  return "$rc"
}

main() {
  : "${GH_RUNNER_TOKEN:?missing}" "${GH_REPO_URL:?missing}" "${RUNNER_LABELS:?missing}"
  : "${RUNNER_VERSION:?missing}" "${RUNNER_URL:?missing}" "${RUNNER_SHA256:?missing}"
  report "host=$(hostname) boot=$(uptime -s | tr ' ' T)"

  # First boot runs cloud-init and the bootstrap with the scale set's expired token.
  timeout 1200 cloud-init status --wait >/dev/null 2>&1
  report "cloud_init=$(cloud-init status 2>/dev/null | awk '{print $2}')"
  # runcmd queues the unit with --no-block, so it can still be inactive with a pending job.
  local i
  for i in $(seq 1 150); do
    [[ $(unit_state "$UNIT") == activating ]] || systemctl list-jobs --no-legend 2>/dev/null | grep -F "$UNIT" >/dev/null || break
    sleep 10
  done
  report "first_bootstrap=$(unit_state "$UNIT")"

  [[ -f $ENV_FILE ]] || { report "error=runner_env_missing"; return 3; }
  RUNNER_USER=$(set -a && . "$ENV_FILE" && echo "${RUNNER_USER:-azureuser}")
  RUNNER_HOME=/home/$RUNNER_USER/actions-runner
  command -v docker >/dev/null || { report "error=docker_missing"; return 3; }
  report "docker_server=$(timeout 10s docker version --format '{{.Server.Version}}' 2>/dev/null)"
  timeout 600 docker pull -q ubuntu:22.04 >/dev/null || { report "error=image_pull_failed"; return 3; }
  smoke pre_smoke --network host || return 3

  local installed
  installed=$(runner_version)
  report "runner_version_before=${installed:-none}"
  if [[ $installed != "$RUNNER_VERSION" ]]; then
    install_runner || { report "error=runner_install_failed"; return 4; }
  fi
  report "runner_version=$(runner_version)"

  local tmp rc
  tmp=$(mktemp /opt/gh-runner/.runner.env.XXXXXX) || return 4
  chmod 600 "$tmp"
  grep -vE '^(GH_REPO|GH_RUNNER_TOKEN|RUNNER_LABELS|RUNNER_VERSION)=' "$ENV_FILE" >"$tmp"
  printf 'GH_REPO=%s\nGH_RUNNER_TOKEN=%s\nRUNNER_LABELS=%s\nRUNNER_VERSION=%s\n' \
    "$GH_REPO_URL" "$GH_RUNNER_TOKEN" "$RUNNER_LABELS" "$RUNNER_VERSION" >>"$tmp"
  mv -f "$tmp" "$ENV_FILE"
  systemctl reset-failed "$UNIT" 2>/dev/null
  rm -f "$MARKER"
  timeout 1800 systemctl start "$UNIT"
  rc=$?
  sed -i 's/^GH_RUNNER_TOKEN=.*/GH_RUNNER_TOKEN=/' "$ENV_FILE"
  perl -pi -e 's/\Q$ENV{GH_RUNNER_TOKEN}\E/[REDACTED]/g' "$LOG"
  report "bootstrap_rc=$rc bootstrap_state=$(unit_state "$UNIT") marker=$([[ -f $MARKER ]] && echo yes || echo no)"
  if ((rc != 0)); then
    tail -n 15 "$LOG"
    return 4
  fi

  local service
  service=$(find /etc/systemd/system -maxdepth 1 -name 'actions.runner.*.service' -printf '%f\n' | head -1)
  report "runner_json=$(sed '1s/^\xEF\xBB\xBF//' "$RUNNER_HOME/.runner" | jq -c '{agentId, agentName, gitHubUrl}')"
  report "runner_service=$(unit_state "${service:-none}")"
  smoke post_smoke_host --network host || return 5
  smoke post_smoke_default || return 5
}

main 2>&1 | perl -pe 's/\Q$ENV{GH_RUNNER_TOKEN}\E/[REDACTED]/g if length $ENV{GH_RUNNER_TOKEN}'
exit "${PIPESTATUS[0]}"
