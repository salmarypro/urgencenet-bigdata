"""Partie 4 / question 6 - Démonstration DÉTERMINISTE du watermark (topic dédié `urgences_wm_demo`).

On envoie trois événements TRIAGED, un par micro-batch :
  A  event_time = 12:20:00  -> fenêtre [12:20,12:30) ; le watermark passe à 12:20 - 10 min = 12:10
  B  event_time = 12:05:00  -> 15 min de retard par rapport à A : 12:05 < 12:10 -> IGNORÉ
  C  event_time = 12:15:00  ->  5 min de retard : 12:15 >= 12:10 -> ACCEPTÉ, fenêtre [12:10,12:20)

    docker exec -it jupyter python /workspace/src/part4_streaming/watermark_demo.py
"""
import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from kafka import KafkaProducer  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import config  # noqa: E402
from common.spark_session import get_spark  # noqa: E402
from common.streaming import kafka_raw, parse_events  # noqa: E402

TOPIC = "urgences_wm_demo"


def evt(i, hhmmss):
    return {"visit_id": f"V-DEMO-{i}", "patient_id": f"P-9000{i}", "facility_id": "F-012", "city": "Casablanca",
            "status": "TRIAGED", "priority": 2, "wait_minutes": None, "department": "Traumatologie",
            "desk_id": "T-CAS-01", "transfer_to": None, "event_time": f"2026-11-24T{hhmmss}Z"}


def main():
    prod = KafkaProducer(bootstrap_servers=config.KAFKA_BOOTSTRAP.split(","))
    spark = get_spark("UrgenceNet-WatermarkDemo", shuffle_partitions=1, extra={"spark.cores.max": "2"})
    prod.send(TOPIC, key=b"warmup", value=b"{}")      # crée le topic
    prod.flush()

    ev = parse_events(kafka_raw(spark, "latest", topic=TOPIC, group_prefix="urgencenet-wm"))
    agg = (ev.withWatermark("event_ts", "10 minutes").groupBy(F.window("event_ts", "10 minutes")).count()
           .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"), "count"))
    q = (agg.writeStream.queryName("wm_demo").outputMode("update").format("console").option("truncate", "false")
         .trigger(processingTime="3 seconds").start())

    for label, hhmmss in [("A (a l'heure)", "12:20:00"), ("B (retard 15 min)", "12:05:00"), ("C (retard 5 min)", "12:15:00")]:
        time.sleep(9)                                  # > 1 micro-batch entre deux envois
        i = label[0]
        prod.send(TOPIC, key=i.encode(), value=json.dumps(evt(i, hhmmss)).encode())
        prod.flush()
        print(f"\n>>> envoi de l'événement {label} (event_time={hhmmss})\n", flush=True)
        time.sleep(9)
        p = q.lastProgress
        if p:
            print("    watermark =", p.get("eventTime", {}).get("watermark"),
                  "| lignes écartées par le watermark =", (p.get("stateOperators") or [{}])[0].get("numRowsDroppedByWatermark"),
                  flush=True)
    q.stop()
    spark.stop()


if __name__ == "__main__":
    main()
