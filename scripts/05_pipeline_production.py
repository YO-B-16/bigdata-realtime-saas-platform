#!/usr/bin/env python3
"""Partie 5 — Pipeline de production Spark–Kafka.

  1. Nettoyage / dédoublonnage : dropDuplicates(["order_id", "status"]) + watermark 10 min.
  2. Enrichissement : jointure stream-static avec restaurants.json + distance_band.
  3. Sink Silver : Parquet dans lake/silver/orders_clean/ partitionné par city et event_date.
  4. Fenêtrage par ville :
       - tumbling 10 min  : nb commandes, CA, nb annulations ;
       - sliding 10 min (pas 5 min) : taux d'annulation ;
       - session 5 min par courier_id : durée de session de travail.
  5. Sink Gold : Delta Lake dans lake/gold/kpi_city_10min/ (upsert MERGE idempotent),
     puis relecture batch + DESCRIBE HISTORY.
  6. (voir 05b_resume_probe.py) reprise après arrêt via checkpoint / offsets Kafka.

Note : Delta Lake 3.2 ne supporte pas outputMode("update") sur un sink Delta,
on utilise donc foreachBatch + MERGE (upsert idempotent) pour publier les mises à jour
de fenêtres dans la table Gold.
"""
import argparse
import json
import sys
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, functions as F

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from common import (  # noqa: E402
    KAFKA_BOOTSTRAP, KAFKA_TOPIC, ORDER_SCHEMA, RESTAURANT_SCHEMA,
    get_spark, print_cluster_info, s3,
)

WATERMARK = "10 minutes"
SESSION_WATERMARK = "1 minute"
TRIGGER = "10 seconds"

GOLD_TUMBLING = s3("gold/kpi_city_10min")
GOLD_SLIDING = s3("gold/kpi_city_sliding_5min")
GOLD_SESSIONS = s3("gold/courier_sessions")


def upsert_delta(spark, path: str, batch_df: DataFrame, key_cols, label: str) -> None:
    """Écrit un micro-batch dans une table Delta en upsert idempotent (MERGE)."""
    if batch_df.rdd.isEmpty():
        return
    if not DeltaTable.isDeltaTable(spark, path):
        batch_df.write.format("delta").mode("append").option("mergeSchema", "true").save(path)
        print(f"[{label}] table Delta créée : {path} ({batch_df.count()} lignes)", flush=True)
        return
    condition = " AND ".join(f"t.{c} = s.{c}" for c in key_cols)
    target = DeltaTable.forPath(spark, path)
    (
        target.alias("t")
        .merge(batch_df.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=int, default=180)
    parser.add_argument("--starting-offsets", default="latest")
    parser.add_argument("--trigger", default=TRIGGER)
    parser.add_argument("--only", default="silver,tumbling,sliding,sessions",
                        help="sous-ensemble de requêtes à lancer (séparées par des virgules)")
    parser.add_argument("--evidence", default="docs/evidence/partie5_pipeline.json")
    args = parser.parse_args()

    want = {x.strip() for x in args.only.split(",") if x.strip()}

    spark = get_spark("EBD-Partie5-Pipeline-Production")
    print_cluster_info(spark)

    # --- Référentiel statique restaurants (jointure stream-static) ---
    restaurants = (
        spark.read.schema(RESTAURANT_SCHEMA)
        .json(s3("bronze/reference/restaurants.json"))
        .select(
            "restaurant_id", "name", "category", "latitude", "longitude",
            F.col("city").alias("restaurant_city"),
        )
    )
    print(f"Référentiel restaurants : {restaurants.count()} lignes")

    # --- Source Kafka ---
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", "500")
        .load()
    )

    parsed = (
        raw.select(
            F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"),
            F.col("timestamp").alias("ingest_time"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        .select("o.*", "ingest_time", "kafka_partition", "kafka_offset")
    )

    # 1) Nettoyage / dédoublonnage + watermark
    dedup = (
        parsed
        .withWatermark("event_time", WATERMARK)
        .dropDuplicates(["order_id", "status"])
    )

    # 2) Enrichissement : stream-static join + distance_band + date de partition
    enriched = (
        dedup.join(restaurants, on="restaurant_id", how="left")
        .withColumn(
            "distance_band",
            F.when(F.col("distance_km") < 2, F.lit("court"))
             .when(F.col("distance_km") <= 5, F.lit("moyen"))
             .otherwise(F.lit("long")),
        )
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("processing_time", F.current_timestamp())
    )

    queries = []

    # 3) Sink Silver : Parquet partitionné par city et date
    if "silver" not in want:
        q_silver = None
    else:
        q_silver = (
        enriched.select(
            "order_id", "restaurant_id", "customer_id", "city", "status",
            "amount_mad", "items_count", "distance_km", "courier_id",
            "event_time", "event_date", "ingest_time", "processing_time",
            "kafka_partition", "kafka_offset", "name", "category",
            "restaurant_city", "latitude", "longitude", "distance_band",
        )
        .writeStream.format("parquet")
        .queryName("p5_silver_orders_clean")
        .partitionBy("city", "event_date")
        .option("path", s3("silver/orders_clean"))
        .option("checkpointLocation", s3("checkpoints/p5_silver_orders_clean"))
        .outputMode("append")
        .trigger(processingTime=args.trigger)
        .start()
        )
        queries.append(("silver_orders_clean", q_silver))

    # 4a) Fenêtre tumbling 10 min par ville -> Gold Delta (kpi_city_10min)
    tumbling = (
        enriched
        .groupBy(F.window(F.col("event_time"), "10 minutes").alias("w"), F.col("city"))
        .agg(
            F.count("*").alias("nb_events"),
            F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("nb_cancelled"),
        )
        .select(
            F.col("city"),
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "nb_events", "ca_mad", "nb_cancelled",
        )
    )

    def sink_gold_tumbling(batch_df, batch_id):
        upsert_delta(spark, GOLD_TUMBLING, batch_df, ["city", "window_start"], "GOLD-tumbling")
        print(f"[GOLD-tumbling] batch={batch_id} lignes={batch_df.count()}", flush=True)
        (batch_df.orderBy(F.desc("window_start"), "city")
         .show(12, truncate=False))

    if "tumbling" not in want:
        tumbling = None
    q_gold = None
    if tumbling is not None:
      q_gold = (
        tumbling.writeStream
        .queryName("p5_gold_kpi_city_10min")
        .foreachBatch(sink_gold_tumbling)
        .outputMode("update")
        .trigger(processingTime=args.trigger)
        .option("checkpointLocation", s3("checkpoints/p5_gold_kpi_city_10min"))
        .start()
      )
      queries.append(("gold_kpi_city_10min", q_gold))

    # 4b) Fenêtre glissante 10 min / pas 5 min : taux d'annulation par ville -> Gold Delta
    sliding = (
        enriched
        .groupBy(F.window(F.col("event_time"), "10 minutes", "5 minutes").alias("w"), F.col("city"))
        .agg(
            F.count("*").alias("nb_events"),
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("nb_cancelled"),
        )
        .withColumn("cancel_rate", F.round(F.col("nb_cancelled") / F.col("nb_events"), 4))
        .select(
            F.col("city"),
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "nb_events", "nb_cancelled", "cancel_rate",
        )
    )

    def sink_gold_sliding(batch_df, batch_id):
        upsert_delta(spark, GOLD_SLIDING, batch_df, ["city", "window_start"], "GOLD-sliding")
        print(f"[GOLD-sliding] batch={batch_id} lignes={batch_df.count()}", flush=True)
        (batch_df.orderBy(F.desc("window_start"), "city")
         .select("city", "window_start", "window_end", "nb_events", "nb_cancelled", "cancel_rate")
         .show(8, truncate=False))

    q_sliding = None
    if "sliding" in want:
      q_sliding = (
        sliding.writeStream
        .queryName("p5_gold_sliding_cancel_rate")
        .foreachBatch(sink_gold_sliding)
        .outputMode("update")
        .trigger(processingTime=args.trigger)
        .option("checkpointLocation", s3("checkpoints/p5_gold_sliding"))
        .start()
      )
      queries.append(("gold_sliding_cancel_rate", q_sliding))

    # 4c) Fenêtre session (inactivité 5 min) par courier_id -> durée de session de travail.
    # Spark n'autorise que outputMode("append") pour les session windows ; on utilise donc
    # une source Kafka dédiée avec un watermark court (1 min) pour que les sessions se
    # ferment rapidement en démonstration (gap d'inactivité = 5 min).
    raw_sessions = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", "500")
        .load()
    )
    parsed_sessions = (
        raw_sessions
        .select(F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"))
        .select("o.*")
        .withWatermark("event_time", SESSION_WATERMARK)
    )
    sessions = (
        parsed_sessions
        .groupBy(F.col("courier_id"), F.session_window(F.col("event_time"), "5 minutes").alias("s"))
        .agg(
            F.count("*").alias("nb_events"),
            F.min("event_time").alias("session_start"),
            F.max("event_time").alias("session_end"),
        )
        .withColumn(
            "duration_minutes",
            F.round((F.unix_timestamp("session_end") - F.unix_timestamp("session_start")) / 60.0, 2),
        )
        .select("courier_id", "session_start", "session_end", "duration_minutes", "nb_events")
    )

    def sink_gold_sessions(batch_df, batch_id):
        upsert_delta(spark, GOLD_SESSIONS, batch_df, ["courier_id", "session_start"], "GOLD-sessions")
        print(f"[GOLD-sessions] batch={batch_id} lignes={batch_df.count()}", flush=True)
        (batch_df.orderBy(F.desc("duration_minutes"))
         .show(8, truncate=False))

    q_sessions = None
    if "sessions" in want:
      q_sessions = (
        sessions.writeStream
        .queryName("p5_gold_courier_sessions")
        .foreachBatch(sink_gold_sessions)
        .outputMode("append")
        .trigger(processingTime=args.trigger)
        .option("checkpointLocation", s3("checkpoints/p5_gold_sessions"))
        .start()
      )
      queries.append(("gold_courier_sessions", q_sessions))

    print(f"\n{len(queries)} requêtes streaming démarrées pour {args.duration}s")
    for name, q in queries:
        print(f"  - {name}: id={q.id}")

    t0 = time.time()
    try:
        while time.time() - t0 < args.duration:
            time.sleep(5)
            active = [name for name, q in queries if q.isActive]
            if not active:
                print("[warn] toutes les requêtes sont arrêtées")
                break
            print(f"[{int(time.time() - t0):>3}s] requêtes actives: {len(active)}/{len(queries)}",
                  flush=True)
    finally:
        for _name, q in queries:
            try:
                q.stop()
            except Exception:  # noqa: BLE001
                pass
        print("Toutes les requêtes streaming sont arrêtées.")

    # ------------------------------------------------------------ 5) Relecture batch + historique
    summary = {}
    for label, path in (("kpi_city_10min", GOLD_TUMBLING),
                        ("kpi_city_sliding_5min", GOLD_SLIDING),
                        ("courier_sessions", GOLD_SESSIONS)):
        try:
            df = spark.read.format("delta").load(path)
            n = df.count()
            print(f"\n===== GOLD {label} : {n} lignes ({path}) =====")
            df.orderBy(F.desc(df.columns[1]) if label != "courier_sessions" else F.desc("duration_minutes")) \
              .show(15, truncate=False)
            history = spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
            print(f"----- DESCRIBE HISTORY {label} -----")
            history.select("version", "timestamp", "operation", "operationMetrics") \
                   .show(10, truncate=False)
            summary[label] = {
                "path": path,
                "rows": n,
                "history": [
                    {"version": r["version"], "timestamp": str(r["timestamp"]),
                     "operation": r["operation"],
                     "operationMetrics": {k: str(v) for k, v in (r["operationMetrics"] or {}).items()}}
                    for r in history.limit(10).collect()
                ],
            }
        except Exception as exc:  # noqa: BLE001
            print(f"[warn] Relecture {label} impossible : {exc}")
            summary[label] = {"path": path, "error": str(exc)}

    try:
        silver_count = spark.read.parquet(s3("silver/orders_clean")).count()
        print(f"\nSilver orders_clean : {silver_count} lignes")
        summary["silver_orders_clean_rows"] = silver_count
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] Lecture silver : {exc}")

    evidence = {
        "duration_seconds": args.duration,
        "watermark": WATERMARK,
        "gold": summary,
    }
    Path(args.evidence).parent.mkdir(parents=True, exist_ok=True)
    with open(args.evidence, "w", encoding="utf-8") as fh:
        json.dump(evidence, fh, ensure_ascii=False, indent=2, default=str)
    print(f"Evidence écrite : {args.evidence}")
    spark.stop()


if __name__ == "__main__":
    main()
