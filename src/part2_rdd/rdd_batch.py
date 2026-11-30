"""Partie 2 - Traitement batch avec SparkCore (RDD) sur urgences_history.jsonl.

    python src/part2_rdd/rdd_batch.py
Prérequis : le fichier est dans lake/bronze/history/ (scripts/init_lake.sh).
"""
import json
import os
import sys
from operator import add

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from common import config  # noqa: E402
from common.report_utils import save_json, timed, ui_stages  # noqa: E402
from common.spark_session import get_spark  # noqa: E402


def main():
    spark = get_spark("UrgenceNet-Part2-RDD")
    sc = spark.sparkContext
    res = {"history_path": config.HISTORY_PATH}

    # 1. Chargement + parsing (transformations paresseuses : rien ne s'exécute encore)
    events = sc.textFile(config.HISTORY_PATH).map(json.loads)

    # 2. Filtre : prises en charge (délai d'attente connu)
    care = events.filter(lambda e: e["status"] == "CARE_STARTED")

    # 3. Nombre de prises en charge par ville : map + reduceByKey
    care_by_city_rdd = care.map(lambda e: (e["city"], 1)).reduceByKey(add)

    # 4. Délai moyen par ville : (somme, nombre) en UN seul passage grâce à aggregateByKey
    wait_by_city_rdd = (care.map(lambda e: (e["city"], e["wait_minutes"]))
                            .aggregateByKey((0, 0),
                                            lambda acc, w: (acc[0] + w, acc[1] + 1),   # seqOp (dans la partition)
                                            lambda a, b: (a[0] + b[0], a[1] + b[1]))   # combOp (entre partitions)
                            .mapValues(lambda s: round(s[0] / s[1], 2)))

    # 5. Passages par niveau de priorité (événements TRIAGED)
    prio_rdd = (events.filter(lambda e: e["status"] == "TRIAGED")
                      .map(lambda e: (e["priority"], 1)).reduceByKey(add).sortByKey())

    # 6. Top 5 des établissements par nombre de prises en charge
    top5_rdd = care.map(lambda e: (e["facility_id"], 1)).reduceByKey(add)

    # ---- Actions (déclenchent les jobs) -------------------------------------------------------
    n_events = timed("count_events", events.count, res)
    care_by_city = timed("care_by_city", lambda: sorted(care_by_city_rdd.collect()), res)
    wait_by_city = timed("wait_by_city", lambda: sorted(wait_by_city_rdd.collect()), res)
    prio = timed("prio_counts", prio_rdd.collect, res)
    top5 = timed("top5_facilities", lambda: top5_rdd.takeOrdered(5, key=lambda kv: -kv[1]), res)

    # Chaîne complète en un seul bloc, pour comparer avec la version DataFrame (Partie 3)
    def full_pipeline():
        ev = sc.textFile(config.HISTORY_PATH).map(json.loads)
        c = ev.filter(lambda e: e["status"] == "CARE_STARTED")
        r1 = c.map(lambda e: (e["city"], 1)).reduceByKey(add).collect()
        r2 = (c.map(lambda e: (e["city"], e["wait_minutes"]))
               .aggregateByKey((0, 0), lambda a, w: (a[0] + w, a[1] + 1), lambda a, b: (a[0] + b[0], a[1] + b[1]))
               .mapValues(lambda s: s[0] / s[1]).collect())
        return r1, r2

    timed("pipeline_complet_rdd (care+moyenne/ville, relecture du fichier)", full_pipeline, res, repeat=3)

    print("\n=== Prises en charge et délai moyen par ville (historique brut, doublons inclus) ===")
    wmap = dict(wait_by_city)
    print(f"{'ville':<12}{'prises en charge':>18}{'attente moyenne (min)':>24}")
    for city, n in care_by_city:
        print(f"{city:<12}{n:>18}{wmap[city]:>24}")
    print("\n=== Passages par priorité (TRIAGED) ===")
    for p, n in prio:
        print(f"priorité {p}: {n}")
    print("\n=== Top 5 établissements (prises en charge) ===")
    for f, n in top5:
        print(f"{f}: {n}")

    # 7. Lineage : transformations (lazy) vs actions
    print("\n=== Lineage (toDebugString) du RDD « délai moyen par ville » ===")
    lineage = wait_by_city_rdd.toDebugString().decode()
    print(lineage)
    print("""
Transformations (paresseuses) : textFile, map, filter, reduceByKey, aggregateByKey, mapValues, sortByKey*
Actions (déclenchent un job)  : count, collect, takeOrdered
(*) sortByKey échantillonne les clés pour son partitionnement : il déclenche un petit job préparatoire.""")

    # Bonus : effet des doublons (2 % du flux) sur les indicateurs
    dedup = (events.map(lambda e: ((e["visit_id"], e["status"]), e)).reduceByKey(lambda a, b: a).values())
    n_dedup = dedup.count()
    care_dedup = dedup.filter(lambda e: e["status"] == "CARE_STARTED").count()
    print(f"\n[bonus] événements : {n_events} -> {n_dedup} après dédoublonnage ({n_events - n_dedup} doublons) ;"
          f" prises en charge : {sum(n for _, n in care_by_city)} -> {care_dedup}")

    res.update({"n_events": n_events, "care_by_city": care_by_city, "wait_by_city": wait_by_city,
                "priority": prio, "top5": top5, "lineage": lineage,
                "dedup": {"events_before": n_events, "events_after": n_dedup, "care_before": sum(n for _, n in care_by_city),
                          "care_after": care_dedup},
                "default_parallelism": sc.defaultParallelism,
                "spark_ui": ui_stages(spark)})
    save_json("part2_rdd_results.json", res)
    print("\nSpark UI du driver :", sc.uiWebUrl, "(garder l'application ouverte pour la capture du DAG)")
    if os.getenv("KEEP_ALIVE"):
        input("Entrée pour terminer...")
    spark.stop()


if __name__ == "__main__":
    main()
