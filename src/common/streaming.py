"""Briques Structured Streaming partagées (Parties 4 et 5)."""
import json
import threading
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import config
from .schemas import EVENT_SCHEMA
from .transforms import with_event_ts


def kafka_raw(spark: SparkSession, starting: str = "latest", max_offsets: int | None = None,
              topic: str | None = None, group_prefix: str = "urgencenet") -> DataFrame:
    """Source Kafka : table infinie (key, value, topic, partition, offset, timestamp, ...)."""
    r = (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
         .option("subscribe", topic or config.KAFKA_TOPIC)
         .option("startingOffsets", starting)       # utilisé seulement au PREMIER démarrage (sans checkpoint)
         .option("failOnDataLoss", "false")
         .option("groupIdPrefix", group_prefix))    # groupes visibles dans kafka-consumer-groups.sh --list
    if max_offsets:
        r = r.option("maxOffsetsPerTrigger", str(max_offsets))
    return r.load()


def parse_events(raw: DataFrame) -> DataFrame:
    """value (octets JSON UTF-8) -> colonnes typées avec le schéma explicite de la Partie 3,
    en conservant la provenance Kafka (partition, offset) utile aux preuves d'exactly-once."""
    parsed = (raw.select(F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                         F.col("timestamp").alias("kafka_ts"), F.col("value").cast("string").alias("value"))
                 .withColumn("e", F.from_json("value", EVENT_SCHEMA))
                 .select("kafka_partition", "kafka_offset", "kafka_ts", "e.*"))
    return with_event_ts(parsed).filter(F.col("visit_id").isNotNull())


def file_events(spark: SparkSession, input_dir: str, max_files: int = 1) -> DataFrame:
    """Source de TEST : rejoue des fichiers JSON Lines (un fichier par micro-batch) à la place de Kafka.
    Permet de valider toute la logique de transformation sans broker (voir tests/replay_test.py)."""
    df = (spark.readStream.schema(EVENT_SCHEMA).option("maxFilesPerTrigger", max_files).json(input_dir))
    return (with_event_ts(df)
            .withColumn("kafka_partition", F.lit(None).cast("int")).withColumn("kafka_offset", F.lit(None).cast("long")))


def monitor(queries, every_s: int = 15, stop: threading.Event | None = None):
    """Affiche périodiquement la progression de chaque requête : lignes lues, watermark, lignes écartées,
    offsets de fin. Sert à citer un exemple de log dans le rapport (watermark, événements tardifs)."""
    stop = stop or threading.Event()

    def loop():
        while not stop.is_set():
            for q in queries:
                p = q.lastProgress
                if p:
                    ops = p.get("stateOperators") or [{}]
                    print(f"[{q.name}] batch={p['batchId']} in={p['numInputRows']} "
                          f"watermark={p.get('eventTime', {}).get('watermark')} "
                          f"max_event_time={p.get('eventTime', {}).get('max')} "
                          f"dropped_by_watermark={ops[0].get('numRowsDroppedByWatermark')} "
                          f"end_offsets={json.dumps([s.get('endOffset') for s in p.get('sources', [])])}",
                          flush=True)
            time.sleep(every_s)

    t = threading.Thread(target=loop, daemon=True)
    t.start()
    return stop
