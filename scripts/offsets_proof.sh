#!/usr/bin/env bash
# Partie 5 / question 6 : offsets du checkpoint Spark vs consumer groups Kafka.
# Usage : bash scripts/offsets_proof.sh
# À exécuter (1) avant l'arrêt du pipeline, (2) après le redémarrage, et à joindre au rapport.
set -uo pipefail
MC_IMG=bitnamilegacy/minio-client:latest
KAFKA="docker exec kafka /opt/kafka/bin"

echo "=== 1) Offsets enregistrés par Spark dans le checkpoint (MinIO) : requête Silver ==="
docker run --rm --network urgencenet --entrypoint /bin/sh $MC_IMG -c '
  mc alias set local http://minio:9000 minioadmin minioadmin >/dev/null
  mc ls local/lake/checkpoints/silver_clean/offsets/
  last=$(mc ls local/lake/checkpoints/silver_clean/offsets/ | awk "{print \$NF}" | grep -E "^[0-9]+$" | sort -n | tail -1)
  echo "--- dernier micro-batch planifié : $last"
  mc cat local/lake/checkpoints/silver_clean/offsets/$last
  lastc=$(mc ls local/lake/checkpoints/silver_clean/commits/ | awk "{print \$NF}" | grep -E "^[0-9]+$" | sort -n | tail -1)
  echo "--- dernier micro-batch validé (commit)  : $lastc"
'

echo
echo "=== 2) Fin de log de chaque partition du topic (ce que Kafka possède) ==="
$KAFKA/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic urgences --time -1

echo
echo "=== 3) kafka-consumer-groups.sh --describe : groupes connus du broker ==="
$KAFKA/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
$KAFKA/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups 2>&1 | head -40
cat <<'EOF'

Lecture : Spark crée des groupes `urgencenet-silver-<uuid>-driver-0` mais NE VALIDE PAS ses offsets dans Kafka
(CURRENT-OFFSET = "-" ou groupe absent) : la source de vérité est le checkpoint (1). Un consommateur classique,
lui, committe dans __consumer_offsets. Pour comparer, créer un groupe témoin :
  docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic urgences \
      --group temoin --from-beginning --max-messages 500 > /dev/null
  docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group temoin
EOF
