"""Configuration commune (surchargée par variables d'environnement).

Dans Docker (service jupyter) les valeurs par défaut conviennent. Pour un essai local sans Docker :
    LAKE_BASE=file:///tmp/lake SPARK_MASTER=local[2] DELTA=0 FACILITIES_PATH=data/facilities.json
"""
import os

LAKE_BASE = os.getenv("LAKE_BASE", "s3a://lake").rstrip("/")
SPARK_MASTER = os.getenv("SPARK_MASTER", "spark://spark-master:7077")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "urgences")
DELTA = os.getenv("DELTA", "0") == "1"
FACILITIES_PATH = os.getenv("FACILITIES_PATH", f"{LAKE_BASE}/bronze/reference/facilities.json")
HISTORY_PATH = os.getenv("HISTORY_PATH", f"{LAKE_BASE}/bronze/history/urgences_history.jsonl")


def lake(rel: str) -> str:
    """Chemin complet d'un objet du lake : lake('silver/urgences_clean') -> s3a://lake/silver/urgences_clean"""
    return f"{LAKE_BASE}/{rel.lstrip('/')}"


# Seuils métier communs (Parties 3, 5, 6)
WAIT_SHORT_MAX = 15      # < 15 min -> court
WAIT_LONG_MIN = 45       # > 45 min -> long
