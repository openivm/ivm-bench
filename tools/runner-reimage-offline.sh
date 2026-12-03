#!/usr/bin/env bash
# Run as root by tools/runner-reimage.ts (managed Run Command) right before a reimage.
# Custom labels cannot cover the built-in self-hosted/Linux/X64 selectors, so this stops
# the runner application itself, which takes it offline for every workflow.
# Exit 0: offline. 3: a job is running, nothing changed. 4: state not understood or stop failed.
set -uo pipefail

LISTENER='bin/Runner[.]Listener'
WORKER='bin/Runner[.]Worker'
report() { echo "REPORT $*"; }

mapfile -t units < <(systemctl list-units --type=service --state=active --plain --no-legend 'actions.runner.*' | awk '{print $1}')

if pkill -STOP -f "$LISTENER"; then
  # Frozen, the listener can neither accept a job nor start a worker.
  if pgrep -f "$WORKER" >/dev/null; then
    pkill -CONT -f "$LISTENER"
    report state=busy
    exit 3
  fi
  listener=frozen
elif ((${#units[@]})) || pgrep -f "$WORKER" >/dev/null; then
  report state=unknown units=${#units[@]}
  exit 4
else
  listener=none
fi

# SIGKILL, because a graceful stop resumes the listener, which could then start and cancel
# a job delivered while it was frozen. The unit has Restart=no.
for unit in "${units[@]}"; do
  systemctl kill --signal=SIGKILL "$unit"
  systemctl stop "$unit"
done
pkill -KILL -f "$LISTENER"
sleep 2
if pgrep -f 'bin/Runner[.](Listener|Worker)' >/dev/null; then
  report state=failed
  exit 4
fi
report state=offline listener=$listener units=${#units[@]}
