#!/usr/bin/env bash
# Client MinIO : ./scripts/mc.sh ls --recursive local/lake/     (capture exigée par l'énoncé)
cd "$(dirname "$0")/.."
docker compose run --rm --no-deps --entrypoint sh minio-init -c \
  "mc alias set local http://minio:9000 \$MINIO_ROOT_USER \$MINIO_ROOT_PASSWORD >/dev/null && mc $*"
