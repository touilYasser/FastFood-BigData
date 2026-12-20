#!/usr/bin/env bash
# Lance un script du projet dans le conteneur Jupyter (pilote Spark) : ./scripts/run.sh part2_rdd.py [options]
cd "$(dirname "$0")/.."
script="$1"; shift
docker compose exec -e UI_HOLD="${UI_HOLD:-0}" jupyter python3 "/workspace/src/${script}" "$@"
