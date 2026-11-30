#!/usr/bin/env bash
# Environnement de TEST LOCAL (sans Docker) : PySpark en local[2], lake = dossier lake_local/, Delta désactivé.
# Valide la logique batch, streaming (source fichiers) et graphes ; les jars Kafka/Delta/GraphFrames ne sont
# nécessaires que dans l'environnement Docker.
# Usage : source scripts/local_env.sh
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export LAKE_BASE="file://$ROOT/lake_local"
export SPARK_MASTER="local[2]"
export DELTA=0
export OUTPUT_DIR="$ROOT/outputs"
export FACILITIES_PATH="$ROOT/data/facilities.json"
export HISTORY_PATH="$ROOT/data/urgences_history.jsonl"
export PYTHONPATH="$ROOT/src:${PYTHONPATH:-}"
mkdir -p "$ROOT/lake_local" "$OUTPUT_DIR"
echo "LAKE_BASE=$LAKE_BASE SPARK_MASTER=$SPARK_MASTER DELTA=$DELTA"
