"""Partie 4 - Structured Streaming depuis Kafka : console, Bronze brut, comptages et watermark.

Lancer d'abord le producteur (autre terminal, depuis l'hôte) :
    python producer.py --mode kafka --rate 20
Puis :
    docker exec -it jupyter python /workspace/src/part4_streaming/stream_console.py
Options : --starting earliest|latest   --queries raw,bronze,counts,window   --trigger 10
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.sql import functions as F  # noqa: E402

from common import config  # noqa: E402
from common.spark_session import get_spark  # noqa: E402
from common.streaming import kafka_raw, monitor, parse_events  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--starting", default="latest")
    ap.add_argument("--queries", default="raw,bronze,counts,window")
    ap.add_argument("--trigger", type=int, default=10, help="durée du micro-batch en secondes")
    ap.add_argument("--max-offsets", type=int, default=2000)
    args = ap.parse_args()
    wanted = set(args.queries.split(","))

    spark = get_spark("UrgenceNet-Part4-Streaming", shuffle_partitions=4,
                      extra={"spark.sql.streaming.metricsEnabled": "true"})
    trigger = {"processingTime": f"{args.trigger} seconds"}

    raw = kafka_raw(spark, args.starting, args.max_offsets, group_prefix="urgencenet-p4")
    events = parse_events(raw)                       # 2. from_json + schéma de la Partie 3
    queries = []

    # 3. Flux brut vers la console (append : seules les NOUVELLES lignes sont affichées à chaque micro-batch)
    if "raw" in wanted:
        queries.append(events.select("kafka_partition", "kafka_offset", "visit_id", "facility_id", "status",
                                     "priority", "wait_minutes", "event_time")
                       .writeStream.queryName("console_raw").outputMode("append").format("console")
                       .option("truncate", "false").option("numRows", 8).trigger(**trigger).start())

    # 4. Flux brut (JSON) dans Bronze, checkpoint dédié. On écrit la valeur Kafka telle quelle + sa provenance
    #    (partition, offset) : c'est ce qui permettra de PROUVER l'absence de perte/doublon (Partie 5).
    if "bronze" in wanted:
        bronze = raw.select(F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                            F.col("timestamp").alias("kafka_ts"), F.col("key").cast("string").alias("key"),
                            F.col("value").cast("string").alias("value"))
        queries.append(bronze.writeStream.queryName("bronze_raw").format("json")
                       .option("path", config.lake("bronze/urgences_raw"))
                       .option("checkpointLocation", config.lake("checkpoints/bronze_raw"))
                       .outputMode("append").trigger(**trigger).start())

    # 5. Passages par ville et par priorité (TRIAGED), mode complete : le résultat COMPLET est réaffiché
    if "counts" in wanted:
        counts = (events.filter("status = 'TRIAGED'").groupBy("city", "priority").count()
                  .orderBy("city", "priority"))
        queries.append(counts.writeStream.queryName("count_city_priority").outputMode("complete").format("console")
                       .option("truncate", "false").option("numRows", 25).trigger(**trigger).start())

    # 6. Watermark de 10 minutes + fenêtre de 10 minutes (mode update : seules les fenêtres modifiées s'affichent)
    if "window" in wanted:
        win = (events.withWatermark("event_ts", "10 minutes")
               .filter("status = 'TRIAGED'")
               .groupBy(F.window("event_ts", "10 minutes"), "city").count()
               .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                       "city", "count"))
        queries.append(win.writeStream.queryName("window_wm10").outputMode("update").format("console")
                       .option("truncate", "false").option("numRows", 12).trigger(**trigger).start())

    stop = monitor(queries, every_s=args.trigger * 2)
    print("Requêtes actives :", [q.name for q in queries], "| Ctrl+C pour arrêter")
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
