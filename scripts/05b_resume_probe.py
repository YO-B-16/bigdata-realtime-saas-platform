#!/usr/bin/env python3
"""Partie 5.6 — Preuve de reprise après arrêt (offsets / checkpoint).

Ce job consomme le topic `orders` avec un checkpoint dédié et écrit les événements
dédoublonnés dans une table Delta `silver/resume_probe`. Il est lancé DEUX FOIS :

  1. première exécution : traite le backlog (startingOffsets=earliest) puis s'arrête ;
  2. le producteur continue de publier pendant l'arrêt (2 minutes) ;
  3. deuxième exécution : le checkpoint reprend au dernier offset commité, les
     événements publiés pendant l'arrêt sont traités, sans perte ni doublon.

La comparaison finale se fait avec la vérité terrain calculée par lecture batch
du topic complet (paires order_id/status distinctes).
"""
import argparse
import json
import sys
import time
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from common import (  # noqa: E402
    KAFKA_BOOTSTRAP, KAFKA_TOPIC, ORDER_SCHEMA, get_spark, print_cluster_info, s3,
)

PROBE_TABLE = s3("silver/resume_probe")
PROBE_CKPT = s3("checkpoints/p5_resume_probe")
GROUP_ID = "ebd-p5-resume"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", default="run", help="libellé de la phase (avant/apres)")
    parser.add_argument("--duration", type=int, default=45)
    parser.add_argument("--starting-offsets", default="earliest")
    parser.add_argument("--evidence", default="docs/evidence/partie5_resume.json")
    parser.add_argument("--hold", type=int, default=0)
    args = parser.parse_args()

    spark = get_spark("EBD-Partie5-ResumeProbe")
    print_cluster_info(spark)

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", args.starting_offsets)
        .option("kafka.group.id", GROUP_ID)
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", "2000")
        .load()
    )

    events = (
        raw.select(
            F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        .select("o.*", "kafka_partition", "kafka_offset")
        .withWatermark("event_time", "10 minutes")
        .dropDuplicates(["order_id", "status"])
    )

    q = (
        events.writeStream.format("delta")
        .option("path", PROBE_TABLE)
        .option("checkpointLocation", PROBE_CKPT)
        .outputMode("append")
        .trigger(processingTime="5 seconds")
        .start()
    )

    t0 = time.time()
    while time.time() - t0 < args.duration:
        time.sleep(5)
        print(f"[{int(time.time() - t0):>3}s] probe active={q.isActive}", flush=True)
    q.stop()
    print("Probe arrêtée.")

    # --- Comptage table Delta (résultat du flux)
    probe_df = spark.read.format("delta").load(PROBE_TABLE)
    probe_rows = probe_df.count()
    probe_distinct = probe_df.select("order_id", "status").distinct().count()

    # --- Vérité terrain : lecture batch de tout le topic
    batch = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
        .select(F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"))
        .select("o.*")
    )
    topic_total = batch.count()
    topic_distinct = batch.select("order_id", "status").distinct().count()

    print("\n===== Comparaison table Delta / vérité terrain Kafka =====")
    print(f"probe_rows            = {probe_rows}")
    print(f"probe_distinct_pairs  = {probe_distinct}")
    print(f"topic_total_events    = {topic_total}")
    print(f"topic_distinct_pairs  = {topic_distinct}")
    print(f"pertes (topic_distinct - probe_distinct) = {topic_distinct - probe_distinct}")
    print(f"doublons dans probe                     = {probe_rows - probe_distinct}")

    # --- Contenu du checkpoint offsets (lu via boto3 sur MinIO)
    try:
        import os
        import boto3
        from botocore.client import Config

        s3c = boto3.client(
            "s3",
            endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
            aws_access_key_id=os.environ.get("MINIO_ACCESS_KEY", "minioadmin"),
            aws_secret_access_key=os.environ.get("MINIO_SECRET_KEY", "minioadmin"),
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
            region_name="us-east-1",
        )
        bucket = os.environ.get("MINIO_BUCKET", "lake")
        prefix = "checkpoints/p5_resume_probe/offsets"
        keys = sorted(
            (o["Key"] for o in s3c.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])),
            key=lambda k: int(k.rsplit("/", 1)[-1]) if k.rsplit("/", 1)[-1].isdigit() else -1,
        )
        print(f"\nCheckpoint offsets : {len(keys)} fichiers de batch dans s3://{bucket}/{prefix}")
        for key in keys[-3:]:
            body = s3c.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
            print(f"  {key.rsplit('/', 1)[-1]} -> {body}")
            if key == keys[-1]:
                evidence_offsets = body
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] Lecture checkpoint : {exc}")

    evidence_path = Path(args.evidence)
    history = []
    if evidence_path.exists():
        try:
            history = json.loads(evidence_path.read_text()).get("phases", [])
        except Exception:  # noqa: BLE001
            history = []
    history.append({
        "phase": args.phase,
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "probe_rows": probe_rows,
        "probe_distinct_pairs": probe_distinct,
        "topic_total_events": topic_total,
        "topic_distinct_pairs": topic_distinct,
        "loss": topic_distinct - probe_distinct,
        "duplicates": probe_rows - probe_distinct,
    })
    if "evidence_offsets" in dir():
        history[-1]["latest_checkpoint_offsets"] = evidence_offsets
    evidence_path.parent.mkdir(parents=True, exist_ok=True)
    evidence_path.write_text(json.dumps({"phases": history}, ensure_ascii=False, indent=2))
    print(f"Evidence écrite : {evidence_path}")

    if args.hold:
        time.sleep(args.hold)
    spark.stop()


if __name__ == "__main__":
    main()
