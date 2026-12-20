#!/bin/sh
# Initialise le Data Lake : bucket lake + chargement des fichiers de référence et de l'historique.
set -e
until mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; do
  echo "attente de MinIO..."; sleep 2
done
mc mb --ignore-existing local/lake
if [ -f /data/restaurants.json ]; then
  mc cp /data/restaurants.json local/lake/reference/restaurants.json
fi
if [ -f /data/orders_history.jsonl ]; then
  mc cp /data/orders_history.jsonl local/lake/bronze/history/orders_history.jsonl
else
  echo "ATTENTION : data/orders_history.jsonl absent -> lancez d'abord make history puis make upload"
fi
echo "--- contenu du bucket lake ---"
mc ls --recursive local/lake/
