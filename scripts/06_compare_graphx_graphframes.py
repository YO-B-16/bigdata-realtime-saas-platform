#!/usr/bin/env python3
"""Partie 6.5 — Comparaison GraphFrames (DataFrames/PySpark) vs GraphX (RDD/Scala).

Rapproche sur le même graphe :
  * les degrés (total, in, out) sommet par sommet ;
  * le PageRank (corrélation des classements, différences d'implémentation) ;
  * les composantes connexes ;
  * les temps d'exécution des deux API.

Écrit la table comparative dans lake/gold/graph_analysis/comparison_degrees
et un fichier d'evidence JSON.
"""
import argparse
import json
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from common import get_spark, print_cluster_info, s3  # noqa: E402

GOLD_BASE = "gold/graph_analysis"


def spearman(df, col_a, col_b):
    """Corrélation de Spearman (Pearson sur les rangs) entre deux colonnes."""
    from pyspark.sql.window import Window
    wa = Window.orderBy(F.col(col_a))
    wb = Window.orderBy(F.col(col_b))
    ranked = (df.withColumn("ra", F.row_number().over(wa))
                .withColumn("rb", F.row_number().over(wb)))
    return ranked.select(F.corr("ra", "rb")).first()[0]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--evidence", default="docs/evidence/partie6_comparison.json")
    parser.add_argument("--gf-evidence", default="docs/evidence/partie6_graphframes.json")
    parser.add_argument("--graphx-evidence", default="docs/evidence/partie6_graphx.json")
    args = parser.parse_args()

    spark = get_spark("EBD-Partie6-Comparaison")
    print_cluster_info(spark)

    gf = spark.read.parquet(s3(f"{GOLD_BASE}/degrees_graphframes"))
    gx = spark.read.parquet(s3(f"{GOLD_BASE}/graphx/degrees"))

    print(f"GraphFrames : {gf.count()} sommets | GraphX : {gx.count()} sommets")

    gf_sel = gf.select(
        F.col("id"),
        F.col("tenant_id"),
        F.col("type").alias("vtype"),
        F.col("label"),
        F.col("degree").alias("degree_gf"),
        F.col("inDegree").alias("inDegree_gf"),
        F.col("outDegree").alias("outDegree_gf"),
        F.col("pagerank_gf"),
        F.col("component_gf"),
    )
    gx_sel = gx.select(
        F.col("id"),
        F.col("degree").alias("degree_graphx"),
        F.col("inDegree").alias("inDegree_graphx"),
        F.col("outDegree").alias("outDegree_graphx"),
        F.col("pagerank").alias("pagerank_graphx"),
        F.col("component").alias("component_graphx"),
    )
    compared = gf_sel.join(gx_sel, on="id", how="full_outer")

    # ------------------------------------------------------------------ degrés
    deg_mismatch = compared.filter(F.col("degree_gf") != F.col("degree_graphx")).count()
    in_mismatch = compared.filter(F.col("inDegree_gf") != F.col("inDegree_graphx")).count()
    out_mismatch = compared.filter(F.col("outDegree_gf") != F.col("outDegree_graphx")).count()
    print("\n===== COMPARAISON DES DEGRÉS (même graphe, sommets appariés par id) =====")
    print(f"sommets comparés : {compared.count()}")
    print(f"degree      : {deg_mismatch} différence(s)")
    print(f"inDegree    : {in_mismatch} différence(s)")
    print(f"outDegree   : {out_mismatch} différence(s)")

    print("\nExemples de sommets les plus connectés (les deux API) :")
    (compared.filter(F.col("vtype") == "resource")
     .orderBy(F.desc("degree_gf")).limit(8)
     .select("tenant_id", "id", "degree_gf", "degree_graphx",
             "inDegree_gf", "inDegree_graphx", "pagerank_gf", "pagerank_graphx")
     .show(truncate=False))

    # ------------------------------------------------------------------ PageRank
    pr_corr = spearman(compared.filter(F.col("pagerank_gf").isNotNull() & F.col("pagerank_graphx").isNotNull()),
                       "pagerank_gf", "pagerank_graphx")
    print(f"\n===== PAGERANK : corrélation de Spearman (rangs) = {pr_corr:.4f} =====")
    pr_diff = compared.filter(F.col("pagerank_gf").isNotNull() & F.col("pagerank_graphx").isNotNull()) \
        .select(F.abs(F.col("pagerank_gf") - F.col("pagerank_graphx")).alias("abs_diff"))
    pr_diff_stats = pr_diff.select(F.max("abs_diff").alias("max"), F.avg("abs_diff").alias("avg")).first()
    print(f"écart absolu max = {pr_diff_stats['max']:.4f}, moyenne = {pr_diff_stats['avg']:.4f} "
          f"(normalisations différentes : GraphFrames redistribue la masse des sommets sans "
          f"sortie, GraphX la laisse fuir — seul le classement est comparable)")
    print("Top 5 PageRank GraphFrames vs GraphX :")
    (compared.orderBy(F.desc("pagerank_gf")).limit(5)
     .select("tenant_id", "id", "pagerank_gf", "pagerank_graphx").show(truncate=False))

    # ------------------------------------------------------------------ composantes
    comp = (
        compared.groupBy("tenant_id").agg(
            F.countDistinct("component_gf").alias("components_gf"),
            F.countDistinct("component_graphx").alias("components_graphx"),
        ).orderBy("tenant_id")
    )
    print("\n===== COMPOSANTES CONNEXES PAR TENANT =====")
    comp.show(truncate=False)

    # ------------------------------------------------------------------ écriture Gold
    out_path = s3(f"{GOLD_BASE}/comparison_degrees")
    compared.write.mode("overwrite").parquet(out_path)
    print(f"Table comparative écrite : {out_path}")

    # ------------------------------------------------------------------ timings
    timings_gf, timings_gx = {}, {}
    try:
        timings_gf = json.loads(Path(args.gf_evidence).read_text()).get("timings_seconds", {})
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] evidence graphframes : {exc}")
    try:
        timings_gx = json.loads(Path(args.graphx_evidence).read_text())
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] evidence graphx : {exc}")

    print("\n===== TEMPS D'EXÉCUTION =====")
    print(f"GraphFrames (DataFrames/PySpark) : {timings_gf}")
    print(f"GraphX (RDD/Scala) par tenant    : {timings_gx.get('kpis')}")

    evidence = {
        "vertices_compared": compared.count(),
        "degree_mismatches": deg_mismatch,
        "inDegree_mismatches": in_mismatch,
        "outDegree_mismatches": out_mismatch,
        "pagerank_spearman": pr_corr,
        "pagerank_max_abs_diff": pr_diff_stats["max"],
        "pagerank_avg_abs_diff": pr_diff_stats["avg"],
        "components_per_tenant": [r.asDict() for r in comp.collect()],
        "timings_graphframes": timings_gf,
        "timings_graphx": timings_gx.get("kpis"),
        "comparison_table": out_path,
    }
    Path(args.evidence).parent.mkdir(parents=True, exist_ok=True)
    Path(args.evidence).write_text(json.dumps(evidence, ensure_ascii=False, indent=2, default=str))
    print(f"Evidence écrite : {args.evidence}")
    spark.stop()


if __name__ == "__main__":
    main()
