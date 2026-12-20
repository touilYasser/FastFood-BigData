#!/usr/bin/env bash
# Compare les offsets du checkpoint Spark avec ceux vus par Kafka (Partie 6, étape 6).
set -e
cd "$(dirname "$0")/.."
K="docker compose exec -T kafka /opt/kafka/bin"
echo "=== 1. Fin des logs Kafka par partition (topic orders) ==="
$K/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic orders
echo; echo "=== 2. Consumer groups connus de Kafka ==="
$K/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
echo; echo "=== 3. kafka-consumer-groups.sh --describe (groupe de suivi alimenté par le listener) ==="
$K/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group "${1:-spark-part6-monitor}" || true
echo; echo "=== 4. Checkpoint Spark : dernier fichier offsets de la requête silver (source de vérité) ==="
MC="docker compose run --rm --no-deps --entrypoint sh minio-init -c"
$MC "mc alias set local http://minio:9000 \${MINIO_ROOT_USER} \${MINIO_ROOT_PASSWORD} >/dev/null && \
     mc ls local/lake/checkpoints/part6/silver/offsets/ && \
     last=\$(mc ls local/lake/checkpoints/part6/silver/offsets/ | awk '{print \$NF}' | grep -E '^[0-9]+\$' | sort -n | tail -1) && \
     echo \"--- offsets/\$last ---\" && mc cat local/lake/checkpoints/part6/silver/offsets/\$last"
