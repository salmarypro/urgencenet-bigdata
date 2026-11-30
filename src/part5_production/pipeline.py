"""Partie 5 - Pipeline de production Spark-Kafka : Bronze -> Silver -> Gold.

    producteur (hôte)  : python producer.py --mode kafka --rate 20
    pipeline (jupyter) : docker exec -it jupyter python /workspace/src/part5_production/pipeline.py

Requêtes (toutes redémarrables : l'état vit dans les checkpoints sur MinIO) :
  silver   Kafka -> watermark 10 min + dédoublonnage -> jointure stream-static facilities -> wait_band
           -> Parquet lake/silver/urgences_clean/ partitionné par city et event_date
  gold     Silver (en flux) -> fenêtre TUMBLING 10 min par établissement -> Delta lake/gold/kpi_facility_10min/
  sliding  Silver -> fenêtre SLIDING 10 min / pas 5 min : taux de cas prioritaires (console)
  session  Silver -> session_window (inactivité 5 min) par desk_id : durée d'activité d'un poste (console,
           mode append : une session est émise une fois close, donc ~10 min après son dernier événement)

Mode de test sans Kafka ni Delta : --source files --input-dir <dossier JSONL> --gold-sink parquet-append
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import config  # noqa: E402
from common.schemas import SILVER_SCHEMA  # noqa: E402
from common.spark_session import get_spark  # noqa: E402
from common.streaming import file_events, kafka_raw, monitor, parse_events  # noqa: E402
from common.transforms import enrich, read_facilities  # noqa: E402

WATERMARK = os.getenv("PIPELINE_WATERMARK", "10 minutes")   # exigé par l'énoncé : 10 minutes
SILVER_COLS = ["kafka_partition", "kafka_offset", "visit_id", "patient_id", "facility_id", "name", "facility_type",
               "hospital_group", "department", "status", "priority", "wait_minutes", "wait_band", "desk_id",
               "transfer_to", "event_time", "event_ts", "city", "event_date"]


# ------------------------------------------------------------------------------------------------
# Transformations (fonctions pures : testables avec n'importe quelle source en flux)
# ------------------------------------------------------------------------------------------------
def build_silver(events: DataFrame, facilities: DataFrame) -> DataFrame:
    """1. Nettoyage/dédoublonnage + 2. enrichissement.

    dropDuplicatesWithinWatermark (Spark 3.5) : la clé (visit_id, status) est retenue tant que le watermark
    ne l'a pas dépassée, puis son état est purgé. Avec dropDuplicates(['visit_id','status']) seul, l'état
    grossirait sans limite, car event_time ne fait pas partie de la clé. Les doublons du producteur arrivent
    au plus 90 s après l'original : très en deçà des 10 minutes de watermark.
    """
    clean = (events.withWatermark("event_ts", WATERMARK)
                   .dropDuplicatesWithinWatermark(["visit_id", "status"]))
    return enrich(clean, facilities).select(*SILVER_COLS)


def kpi_tumbling(silver: DataFrame) -> DataFrame:
    """Par établissement et par fenêtre de 10 min : nombre de passages (ARRIVED) et délai d'attente moyen
    (CARE_STARTED)."""
    return (silver.withWatermark("event_ts", WATERMARK)
            .groupBy(F.window("event_ts", "10 minutes"), "facility_id", "city", "hospital_group")
            .agg(F.count(F.when(F.col("status") == "ARRIVED", 1)).alias("n_arrivals"),
                 F.count(F.when(F.col("status") == "CARE_STARTED", 1)).alias("n_care_started"),
                 F.round(F.avg(F.when(F.col("status") == "CARE_STARTED", F.col("wait_minutes"))), 2)
                  .alias("avg_wait_minutes"))
            .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    "facility_id", "city", "hospital_group", "n_arrivals", "n_care_started", "avg_wait_minutes"))


def kpi_sliding(silver: DataFrame) -> DataFrame:
    """Fenêtre glissante 10 min / pas 5 min : taux de cas prioritaires (priorité 1 ou 2) parmi les TRIAGED."""
    return (silver.filter("status = 'TRIAGED'").withWatermark("event_ts", WATERMARK)
            .groupBy(F.window("event_ts", "10 minutes", "5 minutes"), "facility_id", "city", "hospital_group")
            .agg(F.count("*").alias("n_triaged"),
                 F.count(F.when(F.col("priority") <= 2, 1)).alias("n_priority_1_2"))
            .withColumn("priority_rate", F.round(F.col("n_priority_1_2") / F.col("n_triaged"), 3))
            .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    "facility_id", "city", "hospital_group", "n_triaged", "n_priority_1_2", "priority_rate"))


def kpi_session(silver: DataFrame) -> DataFrame:
    """Session par poste de triage : une session se ferme après 5 min sans triage. session_window.end vaut
    (dernier événement + 5 min) : la durée d'activité est donc (end - start) - 5 min."""
    s = F.session_window("event_ts", "5 minutes")
    return (silver.filter("status = 'TRIAGED' AND desk_id IS NOT NULL").withWatermark("event_ts", WATERMARK)
            .groupBy(s, "desk_id", "facility_id", "city")
            .agg(F.count("*").alias("n_triages"))
            .select("desk_id", "facility_id", "city",
                    F.col("session_window.start").alias("session_start"),
                    F.col("session_window.end").alias("session_end"),
                    F.round((F.unix_timestamp("session_window.end") - F.unix_timestamp("session_window.start")) / 60 - 5, 1)
                     .alias("active_minutes"),
                    "n_triages"))


# ------------------------------------------------------------------------------------------------
# Sinks
# ------------------------------------------------------------------------------------------------
GOLD_PATH = config.lake("gold/kpi_facility_10min")
MERGE_COND = "t.facility_id = s.facility_id AND t.window_start = s.window_start"


def delta_upsert(batch_df: DataFrame, batch_id: int):
    """Sink Gold idempotent : MERGE sur (facility_id, window_start). Le mode `update` émet l'agrégat COMPLET de
    chaque fenêtre modifiée ; rejouer un micro-batch (reprise après panne) réécrit donc les mêmes valeurs."""
    from delta.tables import DeltaTable
    spark = batch_df.sparkSession
    if DeltaTable.isDeltaTable(spark, GOLD_PATH):
        (DeltaTable.forPath(spark, GOLD_PATH).alias("t").merge(batch_df.alias("s"), MERGE_COND)
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    else:
        batch_df.write.format("delta").mode("append").save(GOLD_PATH)


def start_gold(kpi: DataFrame, sink: str, trigger: dict):
    w = kpi.writeStream.queryName("gold_kpi_10min").trigger(**trigger)
    ckpt = config.lake("checkpoints/gold_kpi_10min")
    if sink == "delta-merge":
        return w.outputMode("update").foreachBatch(delta_upsert).option("checkpointLocation", ckpt).start()
    if sink == "delta-append":      # une ligne par fenêtre, émise une fois la fenêtre close (latence ~ 10 + 10 min)
        return w.outputMode("append").format("delta").option("path", GOLD_PATH) \
                .option("checkpointLocation", ckpt).start()
    return w.outputMode("append").format("parquet").option("path", GOLD_PATH) \
            .option("checkpointLocation", ckpt).start()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["kafka", "files"], default="kafka")
    ap.add_argument("--input-dir", help="dossier JSONL rejoué (source files, tests)")
    ap.add_argument("--starting", default="earliest", help="offsets de départ au 1er démarrage seulement")
    ap.add_argument("--queries", default="silver,gold,sliding,session")
    ap.add_argument("--gold-sink", choices=["delta-merge", "delta-append", "parquet-append"], default="delta-merge")
    ap.add_argument("--trigger", type=int, default=20, help="secondes entre deux micro-batches")
    ap.add_argument("--max-offsets", type=int, default=5000)
    ap.add_argument("--available-now", action="store_true", help="traite tout le disponible puis s'arrête (tests)")
    args = ap.parse_args()
    wanted = set(args.queries.split(","))
    trigger = {"availableNow": True} if args.available_now else {"processingTime": f"{args.trigger} seconds"}

    spark = get_spark("UrgenceNet-Part5-Pipeline", shuffle_partitions=4)
    silver_path, queries = config.lake("silver/urgences_clean"), []

    def run(qs):
        """availableNow : on attend la fin de chaque requête avant de lancer la suivante (Gold lit le Silver)."""
        if args.available_now:
            for q in qs:
                q.awaitTermination()

    if "silver" in wanted:
        events = (parse_events(kafka_raw(spark, args.starting, args.max_offsets, group_prefix="urgencenet-silver"))
                  if args.source == "kafka" else file_events(spark, args.input_dir))
        silver = build_silver(events, read_facilities(spark))
        q = (silver.writeStream.queryName("silver_clean").format("parquet").outputMode("append")
             .partitionBy("city", "event_date").option("path", silver_path)
             .option("checkpointLocation", config.lake("checkpoints/silver_clean")).trigger(**trigger).start())
        queries.append(q)
        run([q])

    gold_wanted = wanted & {"gold", "sliding", "session"}
    if gold_wanted:
        silver_stream = (spark.readStream.schema(SILVER_SCHEMA).option("maxFilesPerTrigger", 50)
                         .parquet(silver_path))
        gq = []
        if "gold" in wanted:
            gq.append(start_gold(kpi_tumbling(silver_stream), args.gold_sink, trigger))
        if "sliding" in wanted:
            gq.append(kpi_sliding(silver_stream).writeStream.queryName("kpi_sliding_10_5").outputMode("update")
                      .format("console").option("truncate", "false").option("numRows", 10).trigger(**trigger)
                      .option("checkpointLocation", config.lake("checkpoints/gold_sliding")).start())
        if "session" in wanted:
            # session_window n'accepte pas le mode update : les sessions sont émises (append) une fois closes,
            # c'est-à-dire quand le watermark dépasse la fin de session
            gq.append(kpi_session(silver_stream).writeStream.queryName("kpi_session_desk").outputMode("append")
                      .format("console").option("truncate", "false").option("numRows", 10).trigger(**trigger)
                      .option("checkpointLocation", config.lake("checkpoints/gold_session")).start())
        queries += gq
        run(gq)

    if args.available_now:
        spark.stop()
        return
    stop = monitor(queries, every_s=30)
    print("Requêtes actives :", [q.name for q in queries], "| Ctrl+C pour arrêter proprement")
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        for q in queries:
            q.stop()
        spark.stop()


if __name__ == "__main__":
    main()
