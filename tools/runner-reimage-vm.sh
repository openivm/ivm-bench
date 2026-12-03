#!/bin/bash
# Re-registers a freshly reimaged VMSS runner. tools/runner-reimage.ts runs it as root through
# two managed Run Commands, after runner-reimage-offline.sh has waited for first boot and
# stopped any runner that boot registered:
#   PHASE=prepare   Docker smoke, install the RUNNER_VERSION/URL/SHA256 release, then smoke
#                   Docker again on the host and default networks.
#   PHASE=register  GH_RUNNER_TOKEN (protected, minted just before), GH_REPO_URL and
#                   RUNNER_LABELS go into the module's bootstrap, which registers the runner;
#                   the token is scrubbed from disk. Registration is last, so the listener
#                   only comes online once every Docker check has passed.
# Only "REPORT key=value" lines are parsed.
# Exit codes: 3 not ready or Docker failed before the install, 4 install or registration
# failed, 5 Docker failed after the install, 6 the token could not be scrubbed.
set -uo pipefail

ENV_FILE=/opt/gh-runner/runner.env
UNIT=gh-runner-bootstrap.service
MARKER=/var/lib/gh-runner/.bootstrap-complete
LOG=/var/log/gh-runner-bootstrap.log
# perl reads the token from the environment to redact it.
export GH_RUNNER_TOKEN="${GH_RUNNER_TOKEN:-}"

report() { echo "REPORT $*"; }
unit_state() { systemctl show -p ActiveState --value "$1"; }

# Nothing on the instance changes until first boot has finished and no runner is running.
ready() {
  [[ $(cloud-init status 2>/dev/null | awk '{print $2}') == done ]] || { report error=cloud_init_unfinished; return 3; }
  if [[ $(unit_state "$UNIT") == activating ]] || systemctl list-jobs --no-legend 2>/dev/null | grep -F "$UNIT" >/dev/null; then
    report error=first_bootstrap_unfinished
    return 3
  fi
  if pgrep -f 'bin/Runner[.](Listener|Worker)' >/dev/null; then
    report error=runner_running
    return 3
  fi
  [[ -f $ENV_FILE ]] || { report error=runner_env_missing; return 3; }
  RUNNER_USER=$(set -a && . "$ENV_FILE" && echo "${RUNNER_USER:-azureuser}")
  RUNNER_HOME=/home/$RUNNER_USER/actions-runner
}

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
  rm -rf "$RUNNER_HOME"/bin "$RUNNER_HOME"/bin.* "$RUNNER_HOME"/externals "$RUNNER_HOME"/externals.*
  mkdir -p "$RUNNER_HOME"
  tar -xzf "$tarball" -C "$RUNNER_HOME"
  rc=$?
  rm -f "$tarball"
  chown -R "$RUNNER_USER:$RUNNER_USER" "$RUNNER_HOME"
  return "$rc"
}

prepare() {
  : "${RUNNER_VERSION:?missing}" "${RUNNER_URL:?missing}" "${RUNNER_SHA256:?missing}"
  report "host=$(hostname) boot=$(uptime -s | tr ' ' T)"
  ready || return
  command -v docker >/dev/null || { report error=docker_missing; return 3; }
  report "docker_server=$(timeout 10s docker version --format '{{.Server.Version}}' 2>/dev/null)"
  timeout 600 docker pull -q ubuntu:22.04 >/dev/null || { report error=image_pull_failed; return 3; }
  smoke pre_smoke --network host || return 3

  local installed
  installed=$(runner_version)
  report "runner_version_before=${installed:-none}"
  if [[ $installed != "$RUNNER_VERSION" ]]; then
    install_runner || { report error=runner_install_failed; return 4; }
  fi
  report "runner_version=$(runner_version)"
  smoke post_smoke_host --network host || return 5
  smoke post_smoke_default || return 5
}

TMP_ENV=
# Removes the registration token from disk; fails unless every file is verified clean.
scrub() {
  local rc=0 file
  if [[ -n $TMP_ENV ]]; then
    rm -f "$TMP_ENV" || rc=1
  fi
  if [[ -f $ENV_FILE ]]; then
    sed -i 's/^GH_RUNNER_TOKEN=.*/GH_RUNNER_TOKEN=/' "$ENV_FILE" || rc=1
  fi
  if [[ -f $LOG ]]; then
    perl -pi -e 's/\Q$ENV{GH_RUNNER_TOKEN}\E/[REDACTED]/g' "$LOG" || rc=1
  fi
  for file in "$ENV_FILE" "$LOG" ${TMP_ENV:+"$TMP_ENV"}; do
    [[ -e $file ]] || continue
    grep -qF -- "$GH_RUNNER_TOKEN" "$file"
    [[ $? == 1 ]] || rc=1
  done
  return "$rc"
}

register() {
  : "${GH_RUNNER_TOKEN:?missing}" "${GH_REPO_URL:?missing}" "${RUNNER_LABELS:?missing}" "${RUNNER_VERSION:?missing}"
  ready || return
  [[ $(runner_version) == "$RUNNER_VERSION" ]] || { report error=runner_not_prepared; return 4; }

  local rc
  trap 'scrub || { report token_scrubbed=no; exit 6; }' EXIT
  trap 'exit 143' HUP INT TERM
  TMP_ENV=$(mktemp /opt/gh-runner/.runner.env.XXXXXX) || return 4
  chmod 600 "$TMP_ENV"
  grep -vE '^(GH_REPO|GH_RUNNER_TOKEN|RUNNER_LABELS|RUNNER_VERSION)=' "$ENV_FILE" >"$TMP_ENV"
  printf 'GH_REPO=%s\nGH_RUNNER_TOKEN=%s\nRUNNER_LABELS=%s\nRUNNER_VERSION=%s\n' \
    "$GH_REPO_URL" "$GH_RUNNER_TOKEN" "$RUNNER_LABELS" "$RUNNER_VERSION" >>"$TMP_ENV"
  mv -f "$TMP_ENV" "$ENV_FILE" || return 4
  TMP_ENV=
  # The unit stays active after a first boot that registered the runner, and config.sh then
  # refuses the configured runner; --replace takes over its registration without them.
  systemctl stop "$UNIT"
  systemctl reset-failed "$UNIT" 2>/dev/null
  rm -f "$MARKER" "$RUNNER_HOME/.runner" "$RUNNER_HOME/.credentials" "$RUNNER_HOME/.credentials_rsaparams"
  timeout 1800 systemctl start "$UNIT"
  rc=$?
  if ! scrub; then
    trap - EXIT HUP INT TERM
    report token_scrubbed=no
    return 6
  fi
  trap - EXIT HUP INT TERM
  report token_scrubbed=yes
  report "bootstrap_rc=$rc bootstrap_state=$(unit_state "$UNIT") marker=$([[ -f $MARKER ]] && echo yes || echo no)"
  if ((rc != 0)); then
    tail -n 15 "$LOG"
    return 4
  fi

  local service
  service=$(find /etc/systemd/system -maxdepth 1 -name 'actions.runner.*.service' -printf '%f\n' | head -1)
  report "runner_json=$(sed '1s/^\xEF\xBB\xBF//' "$RUNNER_HOME/.runner" | jq -c '{agentId, agentName, gitHubUrl}')"
  report "runner_service=$(unit_state "${service:-none}")"
}

case ${PHASE:-} in
  prepare) prepare 2>&1 ;;
  register) register 2>&1 | perl -pe 's/\Q$ENV{GH_RUNNER_TOKEN}\E/[REDACTED]/g if length $ENV{GH_RUNNER_TOKEN}' ;;
  *) echo "REPORT error=unknown_phase" && false ;;
esac
exit "${PIPESTATUS[0]}"
