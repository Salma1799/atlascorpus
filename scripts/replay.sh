#!/usr/bin/env bash
# Rejeu Kappa : on efface TOUT ce que Spark a calculé (tables + checkpoints) puis on relance le streaming,
# qui relit Kafka depuis l'offset 0. Le script mesure la durée du rejeu (fiche : « temps de rejeu mesuré »).
set -euo pipefail
cd "$(dirname "$0")/.."
echo "== Avant le rejeu =="; docker compose exec -T spark-app python scripts/counts.py || true
docker compose stop stream
docker compose exec -T spark-app bash -c "rm -rf lake/bronze lake/silver lake/gold lake/_checkpoints"
START=$(date +%s)
docker compose start stream
echo "Streaming relancé à $(date +%T) : reconstruction depuis Kafka..."
docker compose exec -T spark-app python scripts/wait_replay.py
echo "Durée totale du rejeu : $(( $(date +%s) - START )) s"
