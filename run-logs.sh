#!/usr/bin/env bash
set -u
mkdir -p logs
bash run-tests.sh fixed > logs/fixed.log 2>&1
echo "exit=$?" >> logs/fixed.log
bash run-tests.sh buggy > logs/buggy.log 2>&1
echo "exit=$?" >> logs/buggy.log
