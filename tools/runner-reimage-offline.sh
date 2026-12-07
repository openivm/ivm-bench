#!/usr/bin/env bash
# Run as root by tools/runner-reimage.ts (managed Run Command) before a reimage and again
# on the first boot after it. Custom labels cannot cover the built-in self-hosted/Linux/X64
# selectors, so this stops the runner application itself, which takes it offline for every
# workflow. With WAIT_FIRST_BOOT=1 it first waits for cloud-init and the module's bootstrap,
# which registers the runner when the token in the scale set model is still valid.
# Exit 0: offline. 3: a job is running, nothing changed. 4: state not understood or stop
# failed. 5: first boot has not finished.
set -uo pipefail

LISTENER='bin/Runner[.]Listener'
WORKER='bin/Runner[.]Worker'
BOOTSTRAP=gh-runner-bootstrap.service
report() { echo "REPORT $*"; }
unit_state() { systemctl show -p ActiveState --value "$1"; }
queued() { systemctl list-jobs --no-legend 2>/dev/null | grep -F "$1" >/dev/null; }

if [[ ${WAIT_FIRST_BOOT:-0} == 1 ]]; then
  timeout 1200 cloud-init status --wait >/dev/null 2>&1
  cloud_init=$(cloud-init status 2>/dev/null | awk '{print $2}')
  report "cloud_init=${cloud_init:-unknown}"
  [[ $cloud_init == done ]] || { report state=first_boot_unfinished; exit 5; }
  # runcmd queues the bootstrap with --no-block, so it can be inactive with a pending job.
  for _ in $(seq 1 150); do
    [[ $(unit_state "$BOOTSTRAP") == activating ]] || queued "$BOOTSTRAP" || break
    sleep 10
  done
  report "first_bootstrap=$(unit_state "$BOOTSTRAP")"
  if [[ $(unit_state "$BOOTSTRAP") == activating ]] || queued "$BOOTSTRAP"; then
    report state=first_boot_unfinished
    exit 5
  fi
fi

# Every runner unit, including inactive ones whose start job is still queued.
mapfile -t units < <({
  systemctl list-units --all --type=service --plain --no-legend 'actions.runner.*'
  systemctl list-unit-files --type=service --no-legend 'actions.runner.*'
} | awk '{print $1}' | sort -u)

if pkill -STOP -f "$LISTENER"; then
  # Frozen, the listener can neither accept a job nor start a worker.
  if pgrep -f "$WORKER" >/dev/null; then
    pkill -CONT -f "$LISTENER"
    report state=busy
    exit 3
  fi
  listener=frozen
elif pgrep -f "$WORKER" >/dev/null; then
  report state=unknown worker=without_listener
  exit 4
else
  listener=none
fi

# SIGKILL, because a graceful stop resumes the listener, which could then start and cancel
# a job delivered while it was frozen. The units have Restart=no, and stopping one also
# cancels a queued start.
for unit in "${units[@]}"; do
  systemctl kill --signal=SIGKILL "$unit" 2>/dev/null
  systemctl stop "$unit"
done
pkill -KILL -f "$LISTENER"
sleep 2
for unit in "${units[@]}"; do
  state=$(unit_state "$unit")
  if [[ $state != inactive && $state != failed ]] || queued "$unit"; then
    report state=failed unit=$unit unit_state=$state
    exit 4
  fi
done
if pgrep -f 'bin/Runner[.](Listener|Worker)' >/dev/null; then
  report state=failed
  exit 4
fi
report state=offline listener=$listener units=${#units[@]}
