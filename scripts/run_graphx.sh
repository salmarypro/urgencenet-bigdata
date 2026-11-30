#!/usr/bin/env bash
# Compile et lance le code GraphX (Scala) SANS sbt : le compilateur scalac 2.12.18 est déjà dans $SPARK_HOME/jars.
#   Dans Docker (service jupyter) :  docker exec -it jupyter bash /workspace/scripts/run_graphx.sh
#   Hors Docker                    :  source scripts/local_env.sh && bash scripts/run_graphx.sh
# Alternative avec sbt : (cd graphx && sbt package) puis spark-submit --class GraphXAnalysis target/scala-2.12/*.jar
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SPARK_HOME="${SPARK_HOME:-/opt/spark}"
MASTER="${SPARK_MASTER:-spark://spark-master:7077}"
LAKE="${LAKE_BASE:-s3a://lake}"
OUT="$HERE/graphx/target"
rm -rf "$OUT" && mkdir -p "$OUT/classes"

echo ">> compilation (Scala 2.12 / Spark GraphX)"
java -cp "$SPARK_HOME/jars/*" scala.tools.nsc.Main -usejavacp -nowarn -d "$OUT/classes" \
     "$HERE/graphx/src/main/scala/GraphXAnalysis.scala"
(cd "$OUT/classes" && jar cf "$OUT/urgencenet-graphx.jar" .)

echo ">> exécution sur $MASTER avec lake=$LAKE"
CONF=()
if [[ "$LAKE" == s3a://* ]]; then
  CONF+=(--conf spark.hadoop.fs.s3a.endpoint="${S3_ENDPOINT:-http://minio:9000}"
         --conf spark.hadoop.fs.s3a.access.key="${AWS_ACCESS_KEY_ID:-minioadmin}"
         --conf spark.hadoop.fs.s3a.secret.key="${AWS_SECRET_ACCESS_KEY:-minioadmin}"
         --conf spark.hadoop.fs.s3a.path.style.access=true
         --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem)
fi
if [[ "$MASTER" == spark://* ]]; then
  CONF+=(--conf spark.driver.host="${SPARK_DRIVER_HOST:-jupyter}" --conf spark.driver.bindAddress=0.0.0.0
         --conf spark.driver.port=7078 --conf spark.blockManager.port=7079
         --conf spark.executor.memory="${SPARK_EXECUTOR_MEMORY:-1g}" --conf spark.cores.max="${SPARK_CORES_MAX:-4}")
fi
"$SPARK_HOME/bin/spark-submit" --master "$MASTER" --class GraphXAnalysis --driver-java-options "-Dfile.encoding=UTF-8 -Dstdout.encoding=UTF-8" "${CONF[@]}" \
    --conf spark.sql.session.timeZone=UTC --conf spark.sql.shuffle.partitions=4 \
    "$OUT/urgencenet-graphx.jar" "$LAKE"
