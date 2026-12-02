#!/usr/bin/env bash
# Run Maven, retrying only when a download failed. Maven Central rate-limits shared CI
# runners (HTTP 429). A test failure is never retried: it fails at once, as it should.
set -uo pipefail
log=$(mktemp)
for attempt in 1 2 3 4; do
  mvn -B "$@" 2>&1 | tee "$log"
  status=${PIPESTATUS[0]}
  if [ "$status" -eq 0 ]; then
    exit 0
  fi
  if ! grep -qE 'Could not transfer artifact|Could not resolve dependencies|could not be resolved|status code: 429|HTTP Status: 429' "$log"; then
    exit "$status"
  fi
  echo "mvn-retry: download failed (attempt $attempt); retrying in $((attempt * 20)) s" >&2
  sleep $((attempt * 20))
done
exit "$status"
