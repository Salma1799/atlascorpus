#!/usr/bin/env bash
# Rejeu Kappa : on efface TOUT ce que Spark a calculé (tables + checkpoints)
# puis on relance le streaming, qui relit Kafka depuis l'offset 0.
# Le modèle entraîné et Kafka sont conservés.
set -euo pipefail
cd "$(dirname "$0")/.."
echo "Avant :"; docker compose exec -T spark-app python scripts/counts.py || true
docker compose stop stream
docker compose exec -T spark-app bash -c "rm -rf lake/bronze lake/silver lake/gold lake/_checkpoints"
docker compose start stream
echo "Streaming relancé : Bronze/Silver/Gold sont reconstruits depuis Kafka."
echo "Attendez 1 à 2 minutes puis : docker compose exec spark-app python scripts/counts.py"
