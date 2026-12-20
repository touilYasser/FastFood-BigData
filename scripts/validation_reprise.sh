#!/usr/bin/env bash
set -e
cd /workspace
export PYTHONUNBUFFERED=1
mkdir -p captures_ecran/validation_reprise
out=captures_ecran/validation_reprise
python3 src/part6_pipeline.py --watermark '2 minutes' --duration 40 > "$out/flux_avant.log" 2>&1
SPARK_MASTER='local[2]' python3 src/part6_verify.py --label avant > "$out/avant.log" 2>&1
sleep 120
python3 src/part6_pipeline.py --watermark '2 minutes' --duration 60 > "$out/flux_apres.log" 2>&1
SPARK_MASTER='local[2]' python3 src/part6_verify.py --label apres > "$out/apres.log" 2>&1
echo OK > "$out/etat.txt"
