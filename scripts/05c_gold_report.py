#!/usr/bin/env python3
"""Partie 5.5 — Relecture batch des tables Gold Delta + DESCRIBE HISTORY.

Job batch séparé (JVM dédié) pour produire les preuves de la Partie 5 :
  * contenu des tables Delta Gold (kpi_city_10min, kpi_city_sliding_5min, courier_sessions) ;
  * DESCRIBE HISTORY sur la table Delta Gold (versions, opérations, métriques MERGE) ;
  * comptage des couches Silver / Gold.
"""
import argparse
import json
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from common import get_spark, print_cluster_info, s3  # noqa: E402

TABLES = [
    ("kpi_city_10min", s3("gold/kpi_city_10min"), "window_start"),
    ("kpi_city_sliding_5min", s3("gold/kpi_city_sliding_5min"), "window_start"),
    ("courier_sessions", s3("gold/courier_sessions"), "duration_minutes"),
]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--evidence", default="docs/evidence/partie5_gold_report.json")
    args = parser.parse_args()

    spark = get_spark("EBD-Partie5-GoldReport")
    print_cluster_info(spark)

    report = {"tables": {}, "silver": {}}

    for name, path, order_col in TABLES:
        try:
            df = spark.read.format("delta").load(path)
            n = df.count()
            print(f"\n===== GOLD {name} : {n} lignes — {path} =====")
            df.printSchema()
            df.orderBy(F.desc(order_col)).show(15, truncate=False)
            history = spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
            hist_rows = [
                {
                    "version": r["version"],
                    "timestamp": str(r["timestamp"]),
                    "operation": r["operation"],
                    "operationMetrics": {k: str(v) for k, v in (r["operationMetrics"] or {}).items()},
                }
                for r in history.limit(20).collect()
            ]
            print(f"----- DESCRIBE HISTORY {name} ({len(hist_rows)} versions affichées) -----")
            history.select("version", "timestamp", "operation", "operationMetrics") \
                .show(15, truncate=False)
            report["tables"][name] = {
                "path": path,
                "rows": n,
                "columns": df.columns,
                "history_versions": int(history.count()),
                "history": hist_rows,
            }
        except Exception as exc:  # noqa: BLE001
            print(f"[warn] {name} : {exc}")
            report["tables"][name] = {"path": path, "error": str(exc)}

    for label, path in (("orders_clean", s3("silver/orders_clean")),
                        ("orders_history", s3("silver/orders_history"))):
        try:
            df = spark.read.parquet(path)
            n = df.count()
            distinct_orders = df.select("order_id", "status").distinct().count()
            print(f"\nSilver {label} : {n} lignes, {distinct_orders} paires (order_id,status) distinctes")
            report["silver"][label] = {"rows": n, "distinct_order_status": distinct_orders}
        except Exception as exc:  # noqa: BLE001
            print(f"[warn] silver {label} : {exc}")
            report["silver"][label] = {"error": str(exc)}

    Path(args.evidence).parent.mkdir(parents=True, exist_ok=True)
    Path(args.evidence).write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str))
    print(f"Evidence écrite : {args.evidence}")
    spark.stop()


if __name__ == "__main__":
    main()
