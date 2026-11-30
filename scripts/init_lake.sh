#!/usr/bin/env bash
# Prépare le Data Lake : bucket `lake`, arborescence, copie de l'historique en Bronze.
# Usage (depuis la racine du dépôt, conteneurs démarrés) :
#   bash scripts/init_lake.sh
set -euo pipefail

MC="docker run --rm --network urgencenet -v $(pwd)/data:/data:ro --entrypoint /bin/sh bitnamilegacy/minio-client:latest -c"

$MC "
  mc alias set local http://minio:9000 minioadmin minioadmin >/dev/null &&
  mc mb --ignore-existing local/lake &&
  for p in bronze/history bronze/urgences_raw silver/urgences_history silver/urgences_clean \
           gold/kpi_facility_10min gold/graph_analysis checkpoints; do
    echo -n '' | mc pipe local/lake/\$p/.keep ;
  done &&
  mc cp /data/urgences_history.jsonl local/lake/bronze/history/urgences_history.jsonl &&
  mc cp /data/facilities.json        local/lake/bronze/reference/facilities.json &&
  mc ls --recursive local/lake/
"
