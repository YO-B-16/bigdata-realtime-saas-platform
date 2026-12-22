#!/usr/bin/env python3
"""Partie 4 — Structured Streaming depuis Kafka.

  1. Lire le topic `orders` avec spark.readStream.format("kafka").
  2. Convertir `value` en colonnes typées avec from_json + ORDER_SCHEMA.
  3. Afficher le flux brut (sink console, outputMode append).
  4. Écrire en parallèle le flux brut (JSON) dans lake/bronze/orders_raw/ (checkpoint dédié).
  5. Compter les commandes par ville et par statut en console (outputMode complete).
  6. Watermark 10 minutes sur event_time : montrer ce que devient un événement
     arrivant avec 15 minutes de retard (analyse des micro-batches + exemple de log).

Toutes les requêtes sont arrêtées au bout de --duration secondes.
"""
import argparse
import json
import sys
import time
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from common import (  # noqa: E402
    KAFKA_BOOTSTRAP, KAFKA_TOPIC, ORDER_SCHEMA, get_spark, print_cluster_info, s3,
)

WATERMARK_DELAY = "10 minutes"
WINDOW_LEN = "1 minute"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=int, default=120)
    parser.add_argument("--trigger", default="10 seconds")
    parser.add_argument("--starting-offsets", default="latest")
    parser.add_argument("--evidence", default="docs/evidence/partie4_streaming.json")
    args = parser.parse_args()

    spark = get_spark(
        "EBD-Partie4-Streaming-Kafka",
        extra_conf={"spark.sql.streaming.schemaInference": "false"},
    )
    print_cluster_info(spark)

    # 1) Source Kafka
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", "200")
        .load()
    )

    # 2) from_json avec le schéma explicite de la Partie 3
    raw_typed = (
        raw.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_json"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("partition"),
            F.col("offset"),
            F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"),
        )
        .select("kafka_key", "raw_json", "kafka_timestamp", "partition", "offset", "o.*")
    )

    queries = []

    # 3) Flux brut -> console (append)
    q_console_raw = (
        raw.select("partition", "offset", F.col("timestamp").alias("kafka_ts"),
                   F.col("value").cast("string").alias("json"))
        .writeStream.format("console")
        .queryName("p4_console_raw")
        .option("truncate", "false")
        .option("numRows", 3)
        .outputMode("append")
        .trigger(processingTime=args.trigger)
        .option("checkpointLocation", s3("checkpoints/p4_console_raw"))
        .start()
    )
    queries.append(("console_raw_append", q_console_raw))

    # 4) Flux brut (JSON) -> couche Bronze (checkpoint dédié)
    q_bronze = (
        raw_typed.select("kafka_key", "raw_json", "kafka_timestamp", "partition", "offset",
                         "order_id", "restaurant_id", "customer_id", "city", "status",
                         "amount_mad", "items_count", "distance_km", "courier_id", "event_time")
        .writeStream.format("json")
        .queryName("p4_bronze_orders_raw")
        .option("path", s3("bronze/orders_raw"))
        .option("checkpointLocation", s3("checkpoints/p4_orders_raw_bronze"))
        .outputMode("append")
        .trigger(processingTime=args.trigger)
        .start()
    )
    queries.append(("bronze_orders_raw", q_bronze))

    # 5) Comptage par ville x statut -> console (complete)
    counts_city_status = (
        raw_typed.groupBy("city", "status").count()
    )
    q_complete = (
        counts_city_status.writeStream.format("console")
        .queryName("p4_city_status_complete")
        .option("truncate", "false")
        .option("numRows", 40)
        .outputMode("complete")
        .trigger(processingTime=args.trigger)
        .option("checkpointLocation", s3("checkpoints/p4_city_status_complete"))
        .start()
    )
    queries.append(("city_status_complete", q_complete))

    # 6a) Watermark 10 min + fenêtre 1 min -> console (append)
    windowed = (
        raw_typed
        .withWatermark("event_time", WATERMARK_DELAY)
        .groupBy(F.window(F.col("event_time"), WINDOW_LEN), F.col("city"))
        .agg(F.count("*").alias("nb_events"),
             F.round(F.sum("amount_mad"), 2).alias("ca_mad"))
    )
    q_window = (
        windowed.writeStream.format("console")
        .queryName("p4_watermark_window")
        .option("truncate", "false")
        .option("numRows", 20)
        .outputMode("update")
        .trigger(processingTime=args.trigger)
        .option("checkpointLocation", s3("checkpoints/p4_window_watermark"))
        .start()
    )
    queries.append(("window_watermark_update", q_window))

    # 6b) Analyse des événements en retard : comparaison event_time / watermark
    late_state = {"max_event_time": None, "batches": [], "examples": []}

    def analyze_late(batch_df, batch_id):
        rows = batch_df.select("order_id", "status", "city", "event_time").collect()
        if not rows:
            return
        times = [r["event_time"] for r in rows if r["event_time"] is not None]
        if not times:
            return
        batch_max = max(times)
        prev = late_state["max_event_time"]
        global_max = batch_max if prev is None or batch_max > prev else prev
        late_state["max_event_time"] = global_max
        watermark = global_max - pd.Timedelta(minutes=10)
        dropped = [r for r in rows if r["event_time"] is not None and r["event_time"] < watermark]
        # Événements en retard mais encore tolérés (entre 0 et 10 min de retard)
        tolerated = [r for r in rows
                     if r["event_time"] is not None and r["event_time"] <= batch_max
                     and r["event_time"] >= watermark
                     and (batch_max - r["event_time"]).total_seconds() > 60]
        info = {
            "batch_id": batch_id,
            "rows": len(rows),
            "batch_max_event_time": str(batch_max),
            "watermark": str(watermark),
            "dropped_by_watermark": len(dropped),
            "late_but_tolerated": len(tolerated),
        }
        late_state["batches"].append(info)
        print(f"[LATE-ANALYSIS] batch={batch_id} rows={info['rows']} "
              f"batch_max_event_time={info['batch_max_event_time']} "
              f"watermark={info['watermark']} "
              f"dropped_by_watermark={info['dropped_by_watermark']} "
              f"late_but_tolerated={info['late_but_tolerated']}", flush=True)
        for r in dropped[:3]:
            lag = (global_max - r["event_time"]).total_seconds() / 60.0
            ex = {"batch_id": batch_id, "order_id": r["order_id"], "status": r["status"],
                  "city": r["city"], "event_time": str(r["event_time"]),
                  "lag_minutes": round(lag, 1), "outcome": "DROP (retard > watermark 10 min)"}
            if len(late_state["examples"]) < 10:
                late_state["examples"].append(ex)
            print(f"  [DROPPED] order_id={r['order_id']} status={r['status']} "
                  f"city={r['city']} event_time={r['event_time']} retard={lag:.1f} min", flush=True)
        for r in tolerated[:2]:
            lag = (batch_max - r["event_time"]).total_seconds() / 60.0
            print(f"  [TOLERATED] order_id={r['order_id']} status={r['status']} "
                  f"event_time={r['event_time']} retard={lag:.1f} min (<= 10 min)", flush=True)

    q_late = (
        raw_typed.writeStream
        .queryName("p4_late_analysis")
        .foreachBatch(analyze_late)
        .outputMode("append")
        .trigger(processingTime=args.trigger)
        .option("checkpointLocation", s3("checkpoints/p4_late_analysis"))
        .start()
    )
    queries.append(("late_analysis", q_late))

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
            remaining = int(args.duration - (time.time() - t0))
            print(f"[{int(time.time() - t0):>3}s] requêtes actives: {len(active)}/{len(queries)} "
                  f"(restant {remaining}s)", flush=True)
    finally:
        for name, q in queries:
            try:
                q.stop()
            except Exception:  # noqa: BLE001
                pass
        print("Toutes les requêtes streaming sont arrêtées.")

    evidence = {
        "duration_seconds": args.duration,
        "trigger": args.trigger,
        "watermark_delay": WATERMARK_DELAY,
        "window": WINDOW_LEN,
        "late_batches": late_state["batches"],
        "late_examples": late_state["examples"],
        "max_event_time_seen": str(late_state["max_event_time"]),
    }
    Path(args.evidence).parent.mkdir(parents=True, exist_ok=True)
    with open(args.evidence, "w", encoding="utf-8") as fh:
        json.dump(evidence, fh, ensure_ascii=False, indent=2)
    print(f"Evidence écrite : {args.evidence}")
    spark.stop()


if __name__ == "__main__":
    main()
