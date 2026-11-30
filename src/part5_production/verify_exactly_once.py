"""Partie 5 / question 6 - Preuve de reprise sans perte ni doublon.

Principe : Bronze contient, pour chaque message Kafka, sa (partition, offset). Si le traitement est exactly-once :
  * aucun offset n'apparaît deux fois          -> pas de doublon
  * les offsets sont contigus par partition     -> pas de perte (trou = message manquant)
  * Silver ne contient aucune clé (visit_id, status) en double
À lancer AVANT l'arrêt, puis APRÈS le redémarrage :
    python src/part5_production/verify_exactly_once.py --label before
    ... (arrêt du pipeline, producteur actif 2 min, redémarrage, rattrapage) ...
    python src/part5_production/verify_exactly_once.py --label after
"""
import argparse
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import LongType, IntegerType, StringType, StructField, StructType, TimestampType  # noqa: E402

from common import config  # noqa: E402
from common.report_utils import OUTPUT_DIR, save_json  # noqa: E402
from common.spark_session import get_spark  # noqa: E402

BRONZE_SCHEMA = StructType([StructField("kafka_partition", IntegerType()), StructField("kafka_offset", LongType()),
                            StructField("kafka_ts", TimestampType()), StructField("key", StringType()),
                            StructField("value", StringType())])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--label", required=True, choices=["before", "after"])
    args = ap.parse_args()
    spark = get_spark("UrgenceNet-VerifyExactlyOnce", shuffle_partitions=4, extra={"spark.cores.max": "2"})

    bronze = spark.read.schema(BRONZE_SCHEMA).json(config.lake("bronze/urgences_raw"))
    per_part = (bronze.groupBy("kafka_partition")
                .agg(F.count("*").alias("rows"), F.countDistinct("kafka_offset").alias("distinct_offsets"),
                     F.min("kafka_offset").alias("min_offset"), F.max("kafka_offset").alias("max_offset"))
                .withColumn("duplicates", F.col("rows") - F.col("distinct_offsets"))
                .withColumn("gaps", (F.col("max_offset") - F.col("min_offset") + 1) - F.col("distinct_offsets"))
                .orderBy("kafka_partition"))
    per_part.show()
    bronze_rows = bronze.count()

    silver = spark.read.parquet(config.lake("silver/urgences_clean"))
    s_rows = silver.count()
    s_keys = silver.dropDuplicates(["visit_id", "status"]).count()
    print(f"Bronze : {bronze_rows} messages | Silver : {s_rows} lignes, {s_keys} clés (visit_id,status) distinctes "
          f"-> doublons Silver : {s_rows - s_keys}")

    gold_rows = None
    if config.DELTA:
        try:
            g = spark.read.format("delta").load(config.lake("gold/kpi_facility_10min"))
            gold_rows = g.count()
            dup = gold_rows - g.dropDuplicates(["facility_id", "window_start"]).count()
            print(f"Gold Delta : {gold_rows} lignes, doublons (facility_id, window_start) : {dup}")
        except Exception as exc:
            print("Gold Delta illisible :", exc)

    snap = {"label": args.label, "bronze_rows": bronze_rows, "silver_rows": s_rows, "silver_distinct": s_keys,
            "gold_rows": gold_rows, "partitions": [r.asDict() for r in per_part.collect()]}
    save_json(f"exactly_once_{args.label}.json", snap)
    other = os.path.join(OUTPUT_DIR, "exactly_once_before.json")
    if args.label == "after" and os.path.exists(other):
        b = json.load(open(other))
        print(f"\nAvant redémarrage : Bronze={b['bronze_rows']} Silver={b['silver_rows']}")
        print(f"Après redémarrage : Bronze={bronze_rows} Silver={s_rows}")
        ok = all(p["duplicates"] == 0 and p["gaps"] == 0 for p in snap["partitions"]) and s_rows == s_keys
        print("RÉSULTAT :", "reprise sans perte ni doublon" if ok else "ANOMALIE : voir doublons/trous ci-dessus")
    spark.stop()


if __name__ == "__main__":
    main()
