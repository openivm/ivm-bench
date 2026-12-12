#!/usr/bin/env bash
set -euo pipefail

for attempt in 1 2 3; do
  echo "Docker readiness on ${RUNNER_NAME:-$(hostname)} (attempt $attempt/3)"
  if timeout --kill-after=5s 10s docker version --format '{{.Server.Version}}' &&
     timeout --kill-after=5s 30s docker run --rm --network host ubuntu:22.04 \
       /bin/true; then
    exit 0
  fi

  if (( attempt < 3 )); then
    sleep "$((attempt * 5))"
  fi
done

echo "::error title=Docker runner unavailable::Docker could not start a container on ${RUNNER_NAME:-$(hostname)} after three attempts. Retry on a healthy runner."
exit 1
