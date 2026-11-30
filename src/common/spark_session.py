"""Création de la SparkSession (cluster standalone, S3A/MinIO, Delta Lake)."""
import os

from pyspark.sql import SparkSession

from . import config


def get_spark(app_name: str, extra: dict | None = None, shuffle_partitions: int = 8) -> SparkSession:
    b = (SparkSession.builder.appName(app_name).master(config.SPARK_MASTER)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
         .config("spark.ui.showConsoleProgress", "false"))

    # Driver dans le conteneur jupyter : les executors des workers doivent pouvoir le joindre
    if config.SPARK_MASTER.startswith("spark://"):
        b = (b.config("spark.driver.host", os.getenv("SPARK_DRIVER_HOST", "jupyter"))
              .config("spark.driver.bindAddress", "0.0.0.0")
              .config("spark.driver.port", "7078")
              .config("spark.blockManager.port", "7079")
              .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY", "1g"))
              .config("spark.cores.max", os.getenv("SPARK_CORES_MAX", "4")))

    if config.LAKE_BASE.startswith("s3a://"):
        b = (b.config("spark.hadoop.fs.s3a.endpoint", os.getenv("S3_ENDPOINT", "http://minio:9000"))
              .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"))
              .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"))
              .config("spark.hadoop.fs.s3a.path.style.access", "true")
              .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
              .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"))

    if config.DELTA:
        b = (b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
              .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))

    for k, v in (extra or {}).items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    _ship_common(spark)
    return spark


def _ship_common(spark: SparkSession) -> None:
    """Les UDF importées du package `common` sont sérialisées par référence : les executors (autres
    conteneurs, qui ne montent pas le dépôt) doivent donc recevoir ce package -> addPyFile(zip)."""
    import shutil
    import tempfile

    pkg_dir = os.path.dirname(os.path.abspath(__file__))
    base = os.path.join(tempfile.mkdtemp(prefix="urgencenet_"), "common")
    shutil.make_archive(base, "zip", root_dir=os.path.dirname(pkg_dir), base_dir="common")
    spark.sparkContext.addPyFile(base + ".zip")
