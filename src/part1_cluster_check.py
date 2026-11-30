"""Partie 1 - Vérification du cluster : SparkSession connectée au Master.

    docker exec -it jupyter python /workspace/src/part1_cluster_check.py
(ou dans un notebook : %run /workspace/src/part1_cluster_check.py)
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__))))

from common.spark_session import get_spark  # noqa: E402


def main():
    spark = get_spark("UrgenceNet-Part1-ClusterCheck")
    sc = spark.sparkContext
    print("=" * 60)
    print("Version de Spark          :", spark.version)
    print("Master                    :", sc.master)
    print("appName                   :", sc.appName)
    print("applicationId             :", sc.applicationId)
    print("Cœurs (defaultParallelism):", sc.defaultParallelism)
    print("Spark UI (driver)         :", sc.uiWebUrl)
    print("=" * 60)
    # Petit job pour que les executors apparaissent dans la Spark UI (onglet Executors)
    total = sc.parallelize(range(1, 1_000_001), 8).map(lambda x: x * 2).sum()
    print("Job de test (somme de 2*i, i<=1e6) :", total)
    spark.stop()


if __name__ == "__main__":
    main()
