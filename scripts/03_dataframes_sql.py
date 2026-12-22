#!/usr/bin/env python3
"""Partie 3 — Spark SQL et DataFrames.

  1. Lire orders_history.jsonl et restaurants.json avec un schéma explicite (StructType).
  2. CA par ville avec l'API DataFrame, puis en SQL (createOrReplaceTempView + spark.sql).
  3. Joindre commandes + restaurants et calculer le CA par catégorie et par ville.
  4. UDF distance_band(distance_km) (court < 2 km, moyen 2–5 km, long > 5 km),
     comparer avec when/otherwise et mesurer les temps.
  5. Écrire le résultat nettoyé en Parquet partitionné par city dans lake/silver/orders_history/.
  6. explain(True) sur la jointure : plan logique, plan optimisé Catalyst, plan physique.
  7. Benchmark RDD vs DataFrame vs SQL (comparaison des temps).
"""
import argparse
import json
import sys
import time
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from common import (  # noqa: E402
    ORDER_SCHEMA, RESTAURANT_SCHEMA, get_spark, print_cluster_info, s3,
)

HISTORY_PATH = s3("bronze/history/orders_history.jsonl")
RESTAURANTS_PATH = s3("bronze/reference/restaurants.json")


def distance_band_udf_fn(distance_km):
    if distance_km is None:
        return None
    if distance_km < 2:
        return "court"
    if distance_km <= 5:
        return "moyen"
    return "long"


def time_it(fn, runs=3):
    """Exécute fn() `runs` fois et retourne (résultat, médiane en secondes)."""
    timings = []
    result = None
    for _ in range(runs):
        t0 = time.perf_counter()
        result = fn()
        timings.append(time.perf_counter() - t0)
    timings.sort()
    return result, round(timings[len(timings) // 2], 4)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--evidence", default="docs/evidence/partie3_dataframes.json")
    parser.add_argument("--hold", type=int, default=0)
    args = parser.parse_args()

    spark = get_spark("EBD-Partie3-DataFrames-SQL")
    print_cluster_info(spark)

    # ------------------------------------------------------------------ 1)
    orders = spark.read.schema(ORDER_SCHEMA).json(HISTORY_PATH)
    restaurants = spark.read.schema(RESTAURANT_SCHEMA).json(RESTAURANTS_PATH)
    print(f"orders      : {orders.count():,} lignes, {len(orders.columns)} colonnes")
    print(f"restaurants : {restaurants.count():,} lignes")
    orders.printSchema()

    delivered = orders.filter(F.col("status") == F.lit("DELIVERED"))

    # ------------------------------------------------------------------ 2a) DataFrame API
    ca_df = (
        delivered.groupBy("city")
        .agg(
            F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
            F.count("*").alias("nb_delivered"),
            F.round(F.avg("amount_mad"), 2).alias("panier_moyen_mad"),
        )
        .orderBy(F.desc("ca_mad"))
    )

    # ------------------------------------------------------------------ 2b) SQL
    orders.createOrReplaceTempView("orders")
    restaurants.createOrReplaceTempView("restaurants")
    ca_sql = spark.sql("""
        SELECT city,
               ROUND(SUM(amount_mad), 2) AS ca_mad,
               COUNT(*)                  AS nb_delivered,
               ROUND(AVG(amount_mad), 2) AS panier_moyen_mad
        FROM orders
        WHERE status = 'DELIVERED'
        GROUP BY city
        ORDER BY ca_mad DESC
    """)

    print("\n===== CA PAR VILLE — DataFrame API =====")
    ca_df.show(truncate=False)
    print("\n===== CA PAR VILLE — Spark SQL =====")
    ca_sql.show(truncate=False)

    # ------------------------------------------------------------------ 3) Jointure + catégorie
    enriched = (
        orders.join(
            restaurants.select(
                "restaurant_id", "name", "category", "latitude", "longitude",
                F.col("city").alias("restaurant_city"),
            ),
            on="restaurant_id", how="left",
        )
        .withColumn("event_date", F.to_date("event_time"))
    )
    ca_by_category_city = (
        enriched.filter(F.col("status") == F.lit("DELIVERED"))
        .groupBy("category", "city")
        .agg(
            F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
            F.count("*").alias("nb_delivered"),
        )
        .orderBy(F.desc("ca_mad"))
    )
    print("\n===== CA PAR CATÉGORIE ET PAR VILLE =====")
    ca_by_category_city.show(30, truncate=False)

    ca_by_category = (
        enriched.filter(F.col("status") == F.lit("DELIVERED"))
        .groupBy("category")
        .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
             F.count("*").alias("nb_delivered"))
        .orderBy(F.desc("ca_mad"))
    )
    print("\n===== CA PAR CATÉGORIE =====")
    ca_by_category.show(truncate=False)

    # ------------------------------------------------------------------ 4) UDF vs when/otherwise
    distance_band_udf = F.udf(distance_band_udf_fn, StringType())
    enriched_udf = enriched.withColumn("distance_band", distance_band_udf(F.col("distance_km")))
    enriched_native = enriched.withColumn(
        "distance_band",
        F.when(F.col("distance_km") < 2, F.lit("court"))
         .when(F.col("distance_km") <= 5, F.lit("moyen"))
         .otherwise(F.lit("long")),
    )

    def run_udf():
        return (enriched_udf.groupBy("distance_band").count()
                .orderBy("distance_band").collect())

    def run_native():
        return (enriched_native.groupBy("distance_band").count()
                .orderBy("distance_band").collect())

    res_udf, t_udf = time_it(run_udf, runs=3)
    res_native, t_native = time_it(run_native, runs=3)
    print("\n===== distance_band : UDF vs when/otherwise =====")
    print(f"UDF            : {t_udf:.4f} s  -> {[(r['distance_band'], r['count']) for r in res_udf]}")
    print(f"when/otherwise : {t_native:.4f} s  -> {[(r['distance_band'], r['count']) for r in res_native]}")
    print(f"Ratio UDF / natif : {t_udf / t_native if t_native else float('nan'):.2f}x")

    # ------------------------------------------------------------------ 5) Écriture Parquet Silver
    cleaned = (
        enriched_native
        .dropDuplicates(["order_id", "status"])
        .filter(F.col("amount_mad") > 0)
        .filter(F.col("event_time").isNotNull())
        .select(
            "order_id", "restaurant_id", "customer_id", "city", "status",
            "amount_mad", "items_count", "distance_km", "courier_id",
            "event_time", "event_date", "name", "category", "latitude", "longitude",
            "restaurant_city", "distance_band",
        )
    )
    t0 = time.perf_counter()
    (cleaned.write
        .mode("overwrite")
        .partitionBy("city")
        .parquet(s3("silver/orders_history")))
    t_write = time.perf_counter() - t0
    print(f"\nParquet Silver écrit : {s3('silver/orders_history')} (partitionné par city) "
          f"en {t_write:.2f} s")

    # ------------------------------------------------------------------ 6) explain(True) sur la jointure
    join_df = orders.join(restaurants, on="restaurant_id", how="left")
    print("\n===== explain(True) — jointure orders ⋈ restaurants =====")
    join_df.explain(True)
    qe = join_df._jdf.queryExecution()
    logical_plan = qe.logical().toString()
    optimized_plan = qe.optimizedPlan().toString()
    physical_plan = qe.sparkPlan().toString()
    explain_text = (
        "== Parsed / Analyzed Logical Plan ==\n" + logical_plan +
        "\n== Optimized Logical Plan (Catalyst) ==\n" + optimized_plan +
        "\n== Physical Plan ==\n" + physical_plan
    )
    print(f"Stratégie de jointure physique détectée : "
          f"{'BroadcastHashJoin' if 'Broadcast' in physical_plan else 'SortMergeJoin' if 'SortMergeJoin' in physical_plan else 'autre'}")

    # ------------------------------------------------------------------ 7) Benchmark RDD vs DataFrame vs SQL
    def bench_rdd():
        sc = spark.sparkContext
        lines = sc.textFile(HISTORY_PATH)
        parsed = lines.map(lambda l: json.loads(l)) \
                      .filter(lambda e: e.get("status") == "DELIVERED") \
                      .map(lambda e: (e.get("city", "UNKNOWN"), float(e.get("amount_mad") or 0.0))) \
                      .reduceByKey(lambda a, b: a + b)
        return sorted(parsed.collect(), key=lambda kv: -kv[1])

    def bench_df():
        return (orders.filter(F.col("status") == F.lit("DELIVERED"))
                .groupBy("city").agg(F.round(F.sum("amount_mad"), 2).alias("ca"))
                .orderBy(F.desc("ca")).collect())

    def bench_sql():
        return spark.sql("""
            SELECT city, ROUND(SUM(amount_mad), 2) AS ca
            FROM orders WHERE status = 'DELIVERED'
            GROUP BY city ORDER BY ca DESC
        """).collect()

    rdd_res, t_rdd = time_it(bench_rdd, runs=3)
    df_res, t_df = time_it(bench_df, runs=3)
    sql_res, t_sql = time_it(bench_sql, runs=3)
    print("\n===== BENCHMARK CA PAR VILLE (médiane sur 3 exécutions) =====")
    print(f"RDD       : {t_rdd:.4f} s")
    print(f"DataFrame : {t_df:.4f} s")
    print(f"SQL       : {t_sql:.4f} s")

    # ------------------------------------------------------------------ Evidence
    evidence = {
        "spark_version": spark.version,
        "orders_count": orders.count(),
        "restaurants_count": restaurants.count(),
        "ca_by_city_df": [r.asDict() for r in ca_df.collect()],
        "ca_by_city_sql": [r.asDict() for r in ca_sql.collect()],
        "ca_by_category_city": [r.asDict() for r in ca_by_category_city.collect()],
        "ca_by_category": [r.asDict() for r in ca_by_category.collect()],
        "distance_band": {
            "udf": [r.asDict() for r in res_udf],
            "native": [r.asDict() for r in res_native],
            "udf_seconds": t_udf,
            "native_seconds": t_native,
            "ratio_udf_native": round(t_udf / t_native, 2) if t_native else None,
        },
        "silver_write_seconds": round(t_write, 3),
        "explain_join": explain_text,
        "benchmark_rdd_df_sql": {
            "rdd_seconds": t_rdd, "dataframe_seconds": t_df, "sql_seconds": t_sql,
        },
    }
    Path(args.evidence).parent.mkdir(parents=True, exist_ok=True)
    with open(args.evidence, "w", encoding="utf-8") as fh:
        json.dump(evidence, fh, ensure_ascii=False, indent=2)
    print(f"Evidence écrite : {args.evidence}")

    if args.hold:
        print(f"Maintien {args.hold}s — Spark UI : http://localhost:4040")
        time.sleep(args.hold)
    spark.stop()


if __name__ == "__main__":
    main()
