#!/usr/bin/env bash
set -u
mode="${1:-fixed}"
feat=""
if [ "$mode" = "buggy" ]; then
  feat="--features buggy"
fi
overall=0
for target in semaphore_spec executor_spec; do
  echo "===== target: $target ($mode) ====="
  cargo test --color never $feat --test "$target" 2>&1
  rc=$?
  echo "===== $target exit: $rc ====="
  if [ "$rc" -ne 0 ]; then overall=1; fi
done
exit "$overall"
