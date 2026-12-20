.PHONY: build up down history upload part1 part2 part3 part4 part5 part6 verify-avant verify-apres mc kafka-offsets test clean

build:           ; docker compose build
up:              ; docker compose up -d --build && docker compose ps
down:            ; docker compose down
history:         ; python3 producer.py --mode file --n 50000 --restaurants data/restaurants.json --output data/orders_history.jsonl
upload:          ; docker compose run --rm minio-init
part1:           ; ./scripts/run.sh part1_cluster.py
part2:           ; ./scripts/run.sh part2_rdd.py
part3:           ; ./scripts/run.sh part3_sql.py
part4:           ; ./scripts/run.sh part4_graphs.py
part5:           ; ./scripts/run.sh part5_streaming.py --starting-offsets latest
part6:           ; ./scripts/run.sh part6_pipeline.py --starting-offsets earliest
verify-avant:    ; ./scripts/run.sh part6_verify.py --label avant
verify-apres:    ; ./scripts/run.sh part6_verify.py --label apres
mc:              ; ./scripts/mc.sh ls --recursive local/lake/
kafka-offsets:   ; ./scripts/kafka_offsets.sh
test:  ## tests locaux sans Docker (pyspark pip + Java) : lake local dans /tmp/lake
	mkdir -p /tmp/lake/bronze/history /tmp/lake/reference && cp data/restaurants.json /tmp/lake/reference/ && cp data/orders_history.jsonl /tmp/lake/bronze/history/
	LAKE_URI=/tmp/lake SPARK_MASTER=local[2] SPARK_PACKAGES= RESULTS_DIR=/tmp/results python3 src/part2_rdd.py
	LAKE_URI=/tmp/lake SPARK_MASTER=local[2] SPARK_PACKAGES= RESULTS_DIR=/tmp/results python3 src/part3_sql.py
	LAKE_URI=/tmp/lake SPARK_MASTER=local[2] SPARK_PACKAGES= python3 tests/test_graph_logic.py
	LAKE_URI=/tmp/lake SPARK_MASTER=local[4] SPARK_PACKAGES= N_CHUNKS=16 python3 tests/test_streaming_logic.py
clean:           ; docker compose down -v
