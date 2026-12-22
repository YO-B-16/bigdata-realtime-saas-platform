#!/usr/bin/env python3
"""Partie 2 — Traitement batch avec SparkCore (API RDD).

Étapes imposées :
  1. charger orders_history.jsonl en RDD avec sc.textFile() et parser chaque ligne (json.loads) ;
  2. filter : ne garder que les commandes DELIVERED ;
  3. map + reduceByKey : chiffre d'affaires total par ville ;
  4. panier moyen par ville en un seul passage (reduceByKey sur (somme, count)) ;
  5. top 5 des restaurants par nombre de commandes livrées (takeOrdered) ;
  6. afficher le lineage avec toDebugString() et distinguer transformations / actions ;
  7. mesurer le temps d'exécution et écrire les résultats (evidence JSON + Parquet Gold).

L'input est lu depuis MinIO : s3a://lake/bronze/history/orders_history.jsonl
(équivalent de `mc cp orders_history.jsonl local/lake/bronze/history/`).
"""
import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from common import get_spark, print_cluster_info, s3, spark_rest_summary  # noqa: E402


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default=s3("bronze/history/orders_history.jsonl"))
    parser.add_argument("--evidence", default="docs/evidence/partie2_rdd.json")
    parser.add_argument("--hold", type=int, default=0)
    args = parser.parse_args()

    spark = get_spark("EBD-Partie2-RDD-Batch")
    sc = spark.sparkContext
    print_cluster_info(spark)

    t0 = time.time()

    # 1) Chargement + parsing JSON (transformation lazy)
    lines = sc.textFile(args.input)
    orders = lines.map(lambda line: json.loads(line))
    # Cache de sécurité : le RDD est parcouru plusieurs fois (CA, panier, top5)
    orders.cache()

    def safe_amount(ev):
        try:
            return float(ev.get("amount_mad", 0.0) or 0.0)
        except (TypeError, ValueError):
            return 0.0

    parsed_count = orders.count()  # action 1

    # 2) Filtre DELIVERED (transformation)
    delivered = orders.filter(lambda ev: ev.get("status") == "DELIVERED")
    delivered_count = delivered.count()  # action 2

    # 3) CA total par ville : map + reduceByKey (transformation, shuffle)
    ca_by_city = (
        delivered
        .map(lambda ev: (ev.get("city", "UNKNOWN"), safe_amount(ev)))
        .reduceByKey(lambda a, b: a + b)
    )

    # 4) Panier moyen par ville en UN SEUL passage : (somme, nombre)
    sum_count_by_city = (
        delivered
        .map(lambda ev: (ev.get("city", "UNKNOWN"), (safe_amount(ev), 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    )
    panier_by_city = sum_count_by_city.mapValues(
        lambda sc_pair: (round(sc_pair[0] / sc_pair[1], 2), sc_pair[1])
    )

    # 5) Top 5 restaurants par nombre de commandes livrées
    top5 = (
        delivered
        .map(lambda ev: (ev.get("restaurant_id", "?"), 1))
        .reduceByKey(lambda a, b: a + b)
        .takeOrdered(5, key=lambda kv: -kv[1])
    )

    # Lineage AVANT les actions de restitution (toDebugString est une méthode de debug)
    print("\n===== LINEAGE (toDebugString) du RDD panier_by_city =====")
    lineage = panier_by_city.toDebugString()
    print(lineage.decode("utf-8") if isinstance(lineage, bytes) else lineage)

    print("\n===== LINEAGE du RDD top5 =====")
    lineage_top = delivered.map(lambda ev: (ev.get("restaurant_id", "?"), 1)) \
        .reduceByKey(lambda a, b: a + b).toDebugString()
    print(lineage_top.decode("utf-8") if isinstance(lineage_top, bytes) else lineage_top)

    # Actions de restitution
    ca_rows = sorted(ca_by_city.collect(), key=lambda kv: -kv[1])
    panier_rows = sorted(panier_by_city.collect(), key=lambda kv: kv[0])

    print("\n===== CHIFFRE D'AFFAIRES PAR VILLE (commandes DELIVERED) =====")
    print(f"{'ville':<14}{'CA (MAD)':>14}{'panier moyen':>14}{'nb livrées':>12}")
    panier_map = {city: (avg, n) for city, (avg, n) in panier_rows}
    for city, ca in ca_rows:
        avg, n = panier_map.get(city, (0, 0))
        print(f"{city:<14}{ca:>14,.2f}{avg:>14,.2f}{n:>12,}")

    print("\n===== TOP 5 RESTAURANTS (commandes livrées) =====")
    for rest_id, nb in top5:
        print(f"  {rest_id} : {nb} commandes livrées")

    elapsed = time.time() - t0
    print(f"\nTemps total Partie 2 (RDD) : {elapsed:.2f} s")
    rest = spark_rest_summary(spark.sparkContext.applicationId)
    if "error" not in rest:
        print(f"Spark UI : {rest['num_jobs']} jobs, {rest['num_stages']} stages")
        for st in rest["stages"]:
            print(f"  stage {st['stageId']:<3} tasks={st['numTasks']:<4} "
                  f"shuffleRead={st['shuffleReadRecords']} shuffleWrite={st['shuffleWriteRecords']} "
                  f"| {st['name']}")
    print(f"Parsed={parsed_count}  DELIVERED={delivered_count}  "
          f"partitions={orders.getNumPartitions()}")

    # Résultats en Parquet Gold (optionnel, utile pour le dashboard)
    try:
        rows = [(city, round(ca, 2), panier_map.get(city, (0, 0))[0], panier_map.get(city, (0, 0))[1])
                for city, ca in ca_rows]
        df = spark.createDataFrame(rows, ["city", "ca_mad", "panier_moyen_mad", "nb_delivered"])
        df.write.mode("overwrite").parquet(s3("gold/rdd_kpi_city"))
        print(f"Résultats RDD écrits : {s3('gold/rdd_kpi_city')}")
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] Écriture Gold RDD ignorée : {exc}")

    # Evidence JSON pour le rapport
    evidence = {
        "spark_version": spark.version,
        "input": args.input,
        "parsed_events": parsed_count,
        "delivered_events": delivered_count,
        "elapsed_seconds": round(elapsed, 3),
        "stages": rest.get("num_stages"),
        "spark_ui": rest,
        "ca_by_city": [
            {"city": city, "ca_mad": round(ca, 2),
             "panier_moyen_mad": panier_map.get(city, (0, 0))[0],
             "nb_delivered": panier_map.get(city, (0, 0))[1]}
            for city, ca in ca_rows
        ],
        "top5_restaurants": [{"restaurant_id": r, "delivered": n} for r, n in top5],
        "lineage_panier_by_city": (lineage.decode("utf-8") if isinstance(lineage, bytes) else lineage),
    }
    Path(args.evidence).parent.mkdir(parents=True, exist_ok=True)
    with open(args.evidence, "w", encoding="utf-8") as fh:
        json.dump(evidence, fh, ensure_ascii=False, indent=2)
    print(f"Evidence écrite : {args.evidence}")

    if args.hold:
        print(f"Maintien {args.hold}s — Spark UI (DAG/stages) : http://localhost:4040")
        time.sleep(args.hold)
    spark.stop()


if __name__ == "__main__":
    main()
