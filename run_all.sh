#!/usr/bin/env bash
# Full run. Expects SR_* and CH_* variables in the environment.
set -euo pipefail
cd "$(dirname "$0")"
python3 setup.py sr_gen
python3 setup.py sr_imv
python3 setup.py ch_load
python3 setup.py check
python3 check.py 60
for i in 1 2 3; do
  python3 rt.py sr 135 "r$i"
  python3 rt.py ch 135 "r$i"
done
python3 summarize.py
