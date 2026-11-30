"""Partie 3 - Spark SQL et DataFrames sur l'historique (schéma explicite, jointures, UDF, Catalyst, Silver).

    python src/part3_sql/sql_batch.py
"""
import contextlib
import io
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import config  # noqa: E402
from common.report_utils import OUTPUT_DIR, save_json, timed, ui_stages  # noqa: E402
from common.schemas import EVENT_SCHEMA, FACILITY_SCHEMA  # noqa: E402
from common.spark_session import get_spark  # noqa: E402
from common.transforms import enrich, wait_band_col, wait_band_udf, with_event_ts  # noqa: E402


def rows(df, n=50):
    return [r.asDict() for r in df.limit(n).collect()]


def main():
    spark = get_spark("UrgenceNet-Part3-SQL")
    res = {}

    # 1. Lecture avec schéma explicite (aucune inférence : pas de passage supplémentaire sur le fichier)
    ev = with_event_ts(spark.read.schema(EVENT_SCHEMA).json(config.HISTORY_PATH)).cache()
    fac = spark.read.schema(FACILITY_SCHEMA).json(config.FACILITIES_PATH).cache()
    n_raw = ev.count()
    print(f"événements lus : {n_raw} | établissements : {fac.count()}")
    ev.printSchema()

    # 2. Délai moyen par ville : API DataFrame puis SQL
    def wait_df():
        return (ev.filter(F.col("status") == "CARE_STARTED").groupBy("city")
                  .agg(F.count("*").alias("prises_en_charge"), F.round(F.avg("wait_minutes"), 2).alias("attente_moyenne"))
                  .orderBy("city"))

    df_city = wait_df()
    df_city.show()
    ev.createOrReplaceTempView("events")
    fac.createOrReplaceTempView("facilities")
    sql_city = spark.sql("""
        SELECT city, COUNT(*) AS prises_en_charge, ROUND(AVG(wait_minutes), 2) AS attente_moyenne
        FROM events WHERE status = 'CARE_STARTED' GROUP BY city ORDER BY city""")
    sql_city.show()
    assert [tuple(r) for r in df_city.collect()] == [tuple(r) for r in sql_city.collect()], "DataFrame != SQL"
    res["care_wait_by_city_raw"] = rows(df_city)

    # 3. Jointure événements x référentiel : prises en charge et attente par type et par ville
    care_enriched = enrich(ev.filter("status = 'CARE_STARTED'"), fac)
    by_type_city = (care_enriched.groupBy("facility_type", "city")
                    .agg(F.count("*").alias("prises_en_charge"), F.round(F.avg("wait_minutes"), 2).alias("attente_moyenne"))
                    .orderBy("city", "facility_type"))
    by_type_city.show(20, truncate=False)
    res["care_wait_by_type_city_raw"] = rows(by_type_city)

    # 4. UDF vs expressions natives
    banded_udf = care_enriched.withColumn("wait_band", wait_band_udf("wait_minutes"))
    banded_native = care_enriched.withColumn("wait_band", wait_band_col("wait_minutes"))
    d_udf = {r["wait_band"]: r["n"] for r in banded_udf.groupBy("wait_band").agg(F.count("*").alias("n")).collect()}
    d_nat = {r["wait_band"]: r["n"] for r in banded_native.groupBy("wait_band").agg(F.count("*").alias("n")).collect()}
    assert d_udf == d_nat, (d_udf, d_nat)
    print("répartition wait_band :", d_nat)
    res["wait_band_distribution"] = d_nat

    # Mesure : jeu amplifié x100 (1,2 M lignes) écrit vers le sink `noop` (calcul complet, aucun I/O de sortie)
    big = ev.filter("status = 'CARE_STARTED'").select("wait_minutes").crossJoin(spark.range(100).toDF("k"))
    n_big = big.count()
    res["amplified_rows"] = n_big
    timed("wait_band UDF Python (1,2 M lignes)",
          lambda: big.withColumn("b", wait_band_udf("wait_minutes")).write.format("noop").mode("overwrite").save(), res, 3)
    timed("wait_band when/otherwise (1,2 M lignes)",
          lambda: big.withColumn("b", wait_band_col("wait_minutes")).write.format("noop").mode("overwrite").save(), res, 3)

    # 5. Recalcul du délai par auto-jointure ARRIVED x CARE_STARTED (même visit_id) + vérification
    dedup = ev.dropDuplicates(["visit_id", "status"])
    arr = dedup.filter("status = 'ARRIVED'").select("visit_id", F.col("event_ts").alias("t_arrived"))
    cs = dedup.filter("status = 'CARE_STARTED'").select("visit_id", "facility_id", "wait_minutes", F.col("event_ts").alias("t_care"))
    chk = (cs.join(arr, "visit_id", "left")
             .withColumn("wait_recalc", F.floor((F.unix_timestamp("t_care") - F.unix_timestamp("t_arrived")) / 60).cast("int"))
             .withColumn("ecart", F.col("wait_minutes") - F.col("wait_recalc")))
    chk.cache()
    n_cs, n_no_arr = chk.count(), chk.filter("t_arrived IS NULL").count()
    bad = chk.filter("t_arrived IS NOT NULL AND ecart != 0")
    n_bad = bad.count()
    # Hypothèse : saisie manuelle « 1 h 15 » -> 115 (heures*100 + minutes)
    n_typo = bad.filter(F.col("wait_minutes") == (F.col("wait_recalc") / 60).cast("int") * 100 + F.col("wait_recalc") % 60).count()
    print(f"CARE_STARTED (dédoublonnés) : {n_cs} | sans ARRIVED associé : {n_no_arr} | incohérents : {n_bad} "
          f"dont {n_typo} conformes au motif « h*100+min »")
    bad.select("visit_id", "facility_id", "wait_minutes", "wait_recalc", "ecart").orderBy("visit_id").show(8)
    res["consistency"] = {"care_started": n_cs, "without_arrived": n_no_arr, "inconsistent": n_bad, "typo_pattern": n_typo,
                          "examples": rows(bad.select("visit_id", "wait_minutes", "wait_recalc").orderBy("visit_id"), 5)}

    # Même résultat avec une fonction de fenêtre (une seule passe sans jointure)
    w = Window.partitionBy("visit_id")
    win = (dedup.filter("status IN ('ARRIVED','CARE_STARTED')")
                .withColumn("t_arr", F.min(F.when(F.col("status") == "ARRIVED", F.col("event_ts"))).over(w))
                .filter("status = 'CARE_STARTED'")
                .withColumn("wait_win", F.floor((F.unix_timestamp("event_ts") - F.unix_timestamp("t_arr")) / 60)))
    n_win_bad = win.filter("t_arr IS NOT NULL AND wait_win != wait_minutes").count()
    print(f"[fenêtre] incohérents : {n_win_bad} (doit égaler {n_bad})")
    assert n_win_bad == n_bad

    # 6. Dédoublonnage + écriture Silver (Parquet partitionné par ville)
    n_after = dedup.count()
    print(f"dédoublonnage dropDuplicates(['visit_id','status']) : {n_raw} -> {n_after} ({n_raw - n_after} doublons supprimés)")
    res["dedup"] = {"before": n_raw, "after": n_after, "removed": n_raw - n_after}

    corr = chk.select("visit_id", F.col("wait_recalc").alias("wait_fixed"))
    silver = (dedup.join(corr, "visit_id", "left")
              .withColumn("wait_minutes_raw", F.col("wait_minutes"))
              .withColumn("wait_minutes",
                          F.when((F.col("status") == "CARE_STARTED") & F.col("wait_fixed").isNotNull(), F.col("wait_fixed"))
                           .otherwise(F.col("wait_minutes")))
              .drop("wait_fixed"))
    out = config.lake("silver/urgences_history")
    timed("écriture Silver Parquet", lambda: silver.write.mode("overwrite").partitionBy("city").parquet(out), res)
    back = spark.read.parquet(out)
    print(f"Silver relu : {back.count()} lignes, partitions : {sorted(r[0] for r in back.select('city').distinct().collect())}")
    clean_city = (back.filter("status = 'CARE_STARTED'").groupBy("city")
                  .agg(F.count("*").alias("prises_en_charge"), F.round(F.avg("wait_minutes"), 2).alias("attente_moyenne"))
                  .orderBy("city"))
    clean_city.show()
    res["care_wait_by_city_clean"] = rows(clean_city)

    # 7. explain(True) sur la jointure : plan logique, optimisé (Catalyst), physique
    def build_join():
        # DataFrames fraîchement lus (non cachés) : le plan reste lisible, et un QueryExecution neuf est
        # recalculé après chaque changement de configuration (il est mémorisé par DataFrame).
        e = spark.read.schema(EVENT_SCHEMA).json(config.HISTORY_PATH)
        f = spark.read.schema(FACILITY_SCHEMA).json(config.FACILITIES_PATH)
        return (e.filter("status = 'CARE_STARTED'").join(f, "facility_id")
                 .groupBy("type").agg(F.count("*").alias("n"), F.avg("wait_minutes").alias("avg_wait")))

    def explain_str(df):
        b = io.StringIO()
        with contextlib.redirect_stdout(b):
            df.explain(True)
        return b.getvalue()

    plan_auto = explain_str(build_join())
    print(plan_auto)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    plan_smj = explain_str(build_join())
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    with open(os.path.join(OUTPUT_DIR, "part3_explain.txt"), "w", encoding="utf-8") as f:
        f.write("##### Plan avec seuil de broadcast par défaut (10 Mo)\n" + plan_auto +
                "\n\n##### Plan avec spark.sql.autoBroadcastJoinThreshold=-1 (force SortMergeJoin)\n" + plan_smj)
    res["join_strategy_default"] = "BroadcastHashJoin" if "BroadcastHashJoin" in plan_auto else "SortMergeJoin"
    res["join_strategy_forced"] = "SortMergeJoin" if "SortMergeJoin" in plan_smj else "autre"
    print("stratégie par défaut :", res["join_strategy_default"], "| forcée :", res["join_strategy_forced"])

    # 8. Pipeline complet DataFrame (relecture du fichier) pour la comparaison avec le RDD de la Partie 2
    def df_pipeline():
        d = spark.read.schema(EVENT_SCHEMA).json(config.HISTORY_PATH)
        c = d.filter("status = 'CARE_STARTED'").groupBy("city").agg(F.count("*"), F.avg("wait_minutes"))
        return c.collect()

    timed("pipeline_complet_dataframe (care+moyenne/ville, relecture du fichier)", df_pipeline, res, repeat=3)

    res["spark_ui"] = ui_stages(spark)
    save_json("part3_sql_results.json", res)
    print("Spark UI du driver :", spark.sparkContext.uiWebUrl)
    if os.getenv("KEEP_ALIVE"):
        input("Entrée pour terminer...")
    spark.stop()


if __name__ == "__main__":
    main()
