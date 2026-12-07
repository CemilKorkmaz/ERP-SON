#!/usr/bin/env bash
set -u
cd "$(dirname "$0")"
for name in gateway frontend simulator backend; do
  f=".demo-pids/$name.pid"
  if [ -f "$f" ]; then pid=$(cat "$f"); kill "$pid" 2>/dev/null || true; rm -f "$f"; fi
done
echo 'Demo processes stopped (check process manager if a child process remains).'
