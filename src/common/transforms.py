"""Transformations partagées entre le batch (Partie 3), le streaming (Parties 4-5) et le graphe (Partie 6)."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from . import config
from .schemas import EVENT_SCHEMA, FACILITY_SCHEMA


# ---- wait_band : version UDF (Partie 3, point 4) ----------------------------------------------
def wait_band_py(wait_minutes):
    if wait_minutes is None:
        return None
    if wait_minutes < config.WAIT_SHORT_MAX:
        return "court"
    if wait_minutes <= config.WAIT_LONG_MIN:
        return "moyen"
    return "long"


wait_band_udf = F.udf(wait_band_py, StringType())


# ---- wait_band : version native (Catalyst voit l'expression, pas de sérialisation Python) ------
def wait_band_col(col):
    c = F.col(col) if isinstance(col, str) else col
    return (F.when(c.isNull(), F.lit(None).cast("string"))
             .when(c < config.WAIT_SHORT_MAX, "court")
             .when(c <= config.WAIT_LONG_MIN, "moyen")
             .otherwise("long"))


def with_event_ts(df: DataFrame) -> DataFrame:
    """event_time (chaîne ISO UTC) -> colonne timestamp `event_ts`."""
    return df.withColumn("event_ts", F.to_timestamp("event_time", "yyyy-MM-dd'T'HH:mm:ss'Z'"))


def read_facilities(spark: SparkSession) -> DataFrame:
    """Référentiel statique (JSON Lines ou tableau JSON), schéma explicite."""
    return spark.read.schema(FACILITY_SCHEMA).json(config.FACILITIES_PATH)


def read_history(spark: SparkSession) -> DataFrame:
    return spark.read.schema(EVENT_SCHEMA).json(config.HISTORY_PATH)


def enrich(events: DataFrame, facilities: DataFrame) -> DataFrame:
    """Jointure événements -> référentiel (stream-static en Partie 5) + wait_band + date."""
    fac = facilities.select("facility_id", "name", F.col("type").alias("facility_type"),
                            "hospital_group", "beds")
    out = (events.join(F.broadcast(fac), "facility_id", "left")
           .withColumn("wait_band", wait_band_col("wait_minutes"))
           .withColumn("event_date", F.to_date("event_ts")))
    return out
