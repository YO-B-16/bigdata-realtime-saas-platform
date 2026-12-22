"""Configuration partagée par les jobs PySpark du projet.

Centralise :
  * la construction de la SparkSession (master spark://spark-master:7077) ;
  * la configuration S3A vers MinIO (bucket `lake`) ;
  * l'activation de Delta Lake ;
  * les schémas explicites (StructType) des sources orders / restaurants.
"""
import os
import socket

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType, TimestampType,
)

MASTER = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")
DRIVER_HOST = os.environ.get("SPARK_DRIVER_HOST", socket.gethostname())

MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "minioadmin")
BUCKET = os.environ.get("MINIO_BUCKET", "lake")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "orders")


def s3(rel_path: str) -> str:
    """Chemin S3A complet dans le bucket du lac de données."""
    return f"s3a://{BUCKET}/{rel_path.lstrip('/')}"


# ---------------------------------------------------------------------------
# Schémas explicites (aucune inférence)
# ---------------------------------------------------------------------------
ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("restaurant_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("city", StringType(), False),
    StructField("status", StringType(), False),
    StructField("amount_mad", DoubleType(), False),
    StructField("items_count", IntegerType(), False),
    StructField("distance_km", DoubleType(), False),
    StructField("courier_id", StringType(), False),
    StructField("event_time", TimestampType(), False),
])

RESTAURANT_SCHEMA = StructType([
    StructField("restaurant_id", StringType(), False),
    StructField("name", StringType(), False),
    StructField("city", StringType(), False),
    StructField("category", StringType(), False),
    StructField("latitude", DoubleType(), False),
    StructField("longitude", DoubleType(), False),
])


def get_spark(app_name: str, extra_conf: dict = None, enable_delta: bool = True) -> SparkSession:
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(MASTER)
        # Le driver tourne dans le conteneur `jupyter` : les executors doivent
        # pouvoir le joindre par son hostname Docker.
        .config("spark.driver.host", DRIVER_HOST)
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.ui.showConsoleProgress", "false")
        # --- MinIO / S3A ---
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.fast.upload", "true")
    )
    if enable_delta:
        builder = (
            builder
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        )
    if extra_conf:
        for key, value in extra_conf.items():
            builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark


def print_cluster_info(spark: SparkSession) -> None:
    sc = spark.sparkContext
    print("=" * 70)
    print(f"Spark version        : {spark.version}")
    print(f"Master               : {sc.master}")
    print(f"AppName              : {sc.appName}")
    print(f"App ID               : {sc.applicationId}")
    print(f"defaultParallelism   : {sc.defaultParallelism}")
    print("=" * 70)


def spark_rest_summary(app_id: str, ui_port: int = 4040) -> dict:
    """Interroge l'API REST de la Spark UI (http://localhost:4040) pour capturer
    les stages et les jobs (preuve DAG / nombre de stages pour le rapport)."""
    import json
    import urllib.request

    base = f"http://localhost:{ui_port}/api/v1/applications/{app_id}"

    def get(path):
        with urllib.request.urlopen(base + path, timeout=15) as resp:
            return json.load(resp)

    try:
        stages = get("/stages?details=true")
        jobs = get("/jobs")
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)}

    stage_rows = []
    for st in stages:
        stage_rows.append({
            "stageId": st.get("stageId"),
            "name": st.get("name"),
            "numTasks": st.get("numTasks"),
            "status": st.get("status"),
            "shuffleReadRecords": st.get("shuffleReadRecords"),
            "shuffleWriteRecords": st.get("shuffleWriteRecords"),
            "parentIds": st.get("parentIds"),
            "submissionTime": st.get("submissionTime"),
            "completionTime": st.get("completionTime"),
        })
    return {
        "num_stages": len(stages),
        "num_jobs": len(jobs),
        "stages": stage_rows,
        "jobs": [{"jobId": j.get("jobId"), "name": j.get("name"),
                  "stageIds": j.get("stageIds"), "status": j.get("status")}
                 for j in jobs],
    }
