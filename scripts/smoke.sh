#!/usr/bin/env bash
# CLI smoke checks for the BloodQueue binary (help + in-process engine benchmark).
set -euo pipefail
bin="${1:-./app}"
"$bin" help | grep -q "bloodqueue"
"$bin" bench 20000 | grep -q '"ops_per_sec"'
echo "CLI smoke checks passed"
