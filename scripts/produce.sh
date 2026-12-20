#!/usr/bin/env bash
# Producteur Kafka à 20 événements/s depuis l'hôte (nécessite : pip install kafka-python)
cd "$(dirname "$0")/.."
python3 producer.py --mode kafka --rate "${RATE:-20}" --bootstrap localhost:9092 --restaurants data/restaurants.json "$@"
