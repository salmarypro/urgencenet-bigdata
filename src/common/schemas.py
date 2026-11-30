"""Schémas explicites (jamais d'inférence)."""
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

# Même schéma pour l'historique (Partie 3), from_json (Parties 4-5) et le référentiel de lecture.
# event_time reste une chaîne ISO-8601 UTC à la lecture ; la conversion en timestamp est explicite
# (to_timestamp) pour que le watermark porte sur une vraie colonne temporelle.
EVENT_SCHEMA = StructType([
    StructField("visit_id", StringType(), False),
    StructField("patient_id", StringType(), True),
    StructField("facility_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("priority", IntegerType(), True),
    StructField("wait_minutes", IntegerType(), True),
    StructField("department", StringType(), True),
    StructField("desk_id", StringType(), True),
    StructField("transfer_to", StringType(), True),
    StructField("event_time", StringType(), True),
])

from pyspark.sql.types import DoubleType  # noqa: E402

FACILITY_SCHEMA = StructType([
    StructField("facility_id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("hospital_group", StringType(), True),
    StructField("type", StringType(), True),
    StructField("beds", IntegerType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])

STATUSES = ["ARRIVED", "TRIAGED", "CARE_STARTED", "DISCHARGED", "TRANSFERRED"]

# Silver "urgences_clean" (sortie de la Partie 5) : relu en flux par les requêtes Gold. Un flux sur fichiers
# exige un schéma explicite ; city et event_date sont les colonnes de partition (reconstituées depuis les chemins).
from pyspark.sql.types import DateType, LongType, TimestampType  # noqa: E402

SILVER_SCHEMA = StructType([
    StructField("kafka_partition", IntegerType(), True),
    StructField("kafka_offset", LongType(), True),
    StructField("visit_id", StringType(), True),
    StructField("patient_id", StringType(), True),
    StructField("facility_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("facility_type", StringType(), True),
    StructField("hospital_group", StringType(), True),
    StructField("department", StringType(), True),
    StructField("status", StringType(), True),
    StructField("priority", IntegerType(), True),
    StructField("wait_minutes", IntegerType(), True),
    StructField("wait_band", StringType(), True),
    StructField("desk_id", StringType(), True),
    StructField("transfer_to", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("event_ts", TimestampType(), True),
    StructField("city", StringType(), True),
    StructField("event_date", DateType(), True),
])
