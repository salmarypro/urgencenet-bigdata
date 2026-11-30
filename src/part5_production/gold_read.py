"""Partie 5 / question 5 - Relecture en batch de la table Delta Gold et DESCRIBE HISTORY.

    DELTA=1 python src/part5_production/gold_read.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.sql import functions as F  # noqa: E402

from common import config  # noqa: E402
from common.spark_session import get_spark  # noqa: E402


def main():
    os.environ.setdefault("DELTA", "1")
    spark = get_spark("UrgenceNet-GoldRead", shuffle_partitions=4, extra={"spark.cores.max": "2"})
    path = config.lake("gold/kpi_facility_10min")
    gold = spark.read.format("delta").load(path)
    print(f"Table Gold : {gold.count()} lignes")
    gold.orderBy(F.desc("window_start")).show(15, truncate=False)
    print("KPI moyens par groupe hospitalier :")
    (gold.groupBy("hospital_group").agg(F.sum("n_arrivals").alias("arrivees"),
                                        F.round(F.avg("avg_wait_minutes"), 1).alias("attente_moy_min"))
     .orderBy("hospital_group").show())
    print("DESCRIBE HISTORY :")
    spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version", "timestamp", "operation", "operationMetrics") \
         .show(20, truncate=60)
    spark.stop()


if __name__ == "__main__":
    main()
