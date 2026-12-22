#!/usr/bin/env python3
"""Partie 6.2/6.3/6.6/6.7 — Analyse du graphe multi-tenant avec GraphFrames (PySpark).

  * chargement vertices/edges, création du GraphFrame ;
  * contrôle des volumes par tenant et de l'isolation (relations inter-tenant) ;
  * motifs find() : user -> role -> resource (et user -> resource ACCESSED) ;
  * degrés in/out, utilisateurs cumulant les rôles, ressources très accessibles ;
  * PageRank / connectedComponents GraphFrames (pour comparaison avec GraphX) ;
  * anomalies selon des seuils explicites ;
  * export Parquet partitionné par tenant dans lake/gold/graph_analysis/ ;
  * visualisation d'un sous-graphe (SVG + PNG) dans docs/graphs/.
"""
import argparse
import json
import sys
import time
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import networkx as nx  # noqa: E402
from graphframes import GraphFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from common import get_spark, print_cluster_info, s3  # noqa: E402

# --------------------------------------------------------------------------- seuils explicites
MAX_ROLES_PER_USER = 4        # alerte si un utilisateur cumule >= 4 rôles
MAX_ROLE_ACCESS_RESOURCE = 4  # alerte si une ressource est accessible via >= 4 rôles
PRIVILEGED_ROLES = ["super_admin"]

GOLD_BASE = "gold/graph_analysis"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--evidence", default="docs/evidence/partie6_graphframes.json")
    parser.add_argument("--graphs-dir", default="docs/graphs")
    args = parser.parse_args()

    spark = get_spark("EBD-Partie6-GraphFrames")
    print_cluster_info(spark)
    # GraphFrames connectedComponents (algorithme TwoPhase) exige un répertoire de checkpoint
    spark.sparkContext.setCheckpointDir(s3("checkpoints/graphframes"))

    t_start = time.time()
    vertices = spark.read.parquet(s3("silver/graph/vertices"))
    edges = spark.read.parquet(s3("silver/graph/edges"))
    print(f"vertices={vertices.count()} edges={edges.count()}")

    # ------------------------------------------------------------------ 2) comptages + isolation
    v_by_tenant_type = (
        vertices.groupBy("tenant_id", "type").count()
        .orderBy("tenant_id", "type")
    )
    print("\n===== VOLUMES PAR TENANT ET TYPE DE SOMMET =====")
    v_by_tenant_type.show(truncate=False)

    # Table de correspondance id -> tenant pour vérifier les arêtes
    v_tenants = vertices.select(F.col("id").alias("vid_str"),
                                F.col("tenant_id").alias("v_tenant"),
                                F.col("type").alias("v_type"))
    edges_checked = (
        edges
        .join(v_tenants.withColumnRenamed("vid_str", "src").withColumnRenamed("v_tenant", "src_tenant_v")
              .withColumnRenamed("v_type", "src_type"), on="src", how="left")
        .join(v_tenants.withColumnRenamed("vid_str", "dst").withColumnRenamed("v_tenant", "dst_tenant_v")
              .withColumnRenamed("v_type", "dst_type"), on="dst", how="left")
    )
    edges_cross = edges_checked.filter(F.col("src_tenant_v") != F.col("dst_tenant_v"))
    print("\n===== CONTRÔLE D'ISOLATION : ARÊTES INTER-TENANT =====")
    cross_count = edges_cross.count()
    print(f"Nombre d'arêtes inter-tenant détectées : {cross_count}")
    if cross_count:
        (edges_cross.select("src", "dst", "relationship", "src_tenant_v", "dst_tenant_v")
         .show(truncate=False))

    e_by_tenant = (
        edges_checked.groupBy(F.col("src_tenant_v").alias("tenant_id"), "relationship").count()
        .orderBy("tenant_id", "relationship")
    )
    print("\n===== ARÊTES PAR TENANT ET RELATION =====")
    e_by_tenant.show(truncate=False)

    # Graphe « propre » : on retire les arêtes inter-tenant pour les motifs et métriques
    clean_edges = (
        edges_checked.filter(F.col("src_tenant_v") == F.col("dst_tenant_v"))
        .select("src", "dst", "relationship", "weight")
        # colonnes "type" d'arête utilisées par la syntaxe de motifs : [e:HAS_ROLE]
        .withColumn("HAS_ROLE", F.col("relationship") == F.lit("HAS_ROLE"))
        .withColumn("CAN_ACCESS", F.col("relationship") == F.lit("CAN_ACCESS"))
        .withColumn("ACCESSED", F.col("relationship") == F.lit("ACCESSED"))
    )
    # Colonnes « flags » pour la syntaxe de motifs (u:user) / (r:role) / (s:resource)
    v_flags = (
        vertices
        .withColumn("user", F.when(F.col("type") == "user", F.col("id")))
        .withColumn("role", F.when(F.col("type") == "role", F.col("id")))
        .withColumn("resource", F.when(F.col("type") == "resource", F.col("id")))
    )
    g = GraphFrame(v_flags, clean_edges)
    print(f"\nGraphFrame créé : {g.vertices.count()} sommets, {g.edges.count()} arêtes")

    # ------------------------------------------------------------------ 3) motifs
    t0 = time.time()
    # GraphFrames 0.12 : le DSL de motifs ne filtre plus les types dans le motif,
    # on filtre les attributs (type, relationship, tenant) après find().
    motifs = (
        g.find("(u)-[e1]->(r); (r)-[e2]->(res)")
        .filter("e1.relationship = 'HAS_ROLE' AND e2.relationship = 'CAN_ACCESS'")
        .filter("u.type = 'user' AND r.type = 'role' AND res.type = 'resource'")
        .filter("u.tenant_id = r.tenant_id AND r.tenant_id = res.tenant_id")
        .select(
            F.col("u.id").alias("user_id"),
            F.col("u.tenant_id").alias("tenant_id"),
            F.col("u.label").alias("user_label"),
            F.col("r.id").alias("role_id"),
            F.col("r.label").alias("role_label"),
            F.col("res.id").alias("resource_id"),
            F.col("res.label").alias("resource_label"),
        )
    )
    motifs_count = motifs.count()
    motifs_by_tenant = motifs.groupBy("tenant_id").count().orderBy("tenant_id").collect()
    t_motifs = time.time() - t0
    print(f"\n===== MOTIFS (user)-[HAS_ROLE]->(role)-[CAN_ACCESS]->(resource) : "
          f"{motifs_count} chemins (en {t_motifs:.2f}s) =====")
    for r in motifs_by_tenant:
        print(f"  {r['tenant_id']}: {r['count']} chemins")
    print("Utilisateurs ayant le plus de ressources accessibles via leurs rôles :")
    top_reach = (
        motifs.groupBy("tenant_id", "user_id").agg(F.countDistinct("resource_id").alias("resources_reachable"))
        .orderBy(F.desc("resources_reachable")).limit(10)
    )
    top_reach.show(truncate=False)
    top_motifs = motifs.orderBy("tenant_id", "user_id", "role_label", "resource_label").limit(20)
    top_motifs.show(truncate=False)

    # Motif d'accès direct constaté : user -[ACCESSED]-> resource
    t0 = time.time()
    accessed_motifs = (
        g.find("(u)-[e1]->(res)")
        .filter("e1.relationship = 'ACCESSED' AND u.type = 'user' AND res.type = 'resource'")
        .filter("u.tenant_id = res.tenant_id")
        .select(F.col("u.id").alias("user_id"), F.col("u.tenant_id").alias("tenant_id"),
                F.col("res.id").alias("resource_id"), F.col("res.label").alias("resource_label"))
    )
    accessed_count = accessed_motifs.count()
    t_accessed = time.time() - t0
    print(f"\nMotifs ACCESSED user->resource : {accessed_count} (en {t_accessed:.2f}s)")

    # ------------------------------------------------------------------ 4) degrés
    t0 = time.time()
    in_deg = g.inDegrees
    out_deg = g.outDegrees
    # On repart de TOUS les sommets pour inclure les sommets isolés (degré 0),
    # comme le fait GraphX (leftZipJoin sur vertices).
    degrees = (
        vertices.select("id", "tenant_id", "type", "label")
        .join(g.degrees.withColumnRenamed("degree", "degree"), on="id", how="left")
        .join(in_deg, on="id", how="left")
        .join(out_deg, on="id", how="left")
        .na.fill(0, subset=["inDegree", "outDegree", "degree"])
    )
    degrees_count = degrees.count()
    t_degrees = time.time() - t0
    print(f"\n===== DEGRÉS (in/out) : {degrees_count} sommets (en {t_degrees:.2f}s) =====")
    print("Top 10 utilisateurs par nombre de rôles (outDegree sur HAS_ROLE) :")
    user_roles = (
        clean_edges.filter(F.col("relationship") == "HAS_ROLE")
        .groupBy(F.col("src").alias("id")).agg(F.count("*").alias("roles_count"))
    )
    users_deg = (
        degrees.join(user_roles, on="id", how="left")
        .filter(F.col("type") == "user")
        .withColumn("roles_count", F.coalesce(F.col("roles_count"), F.lit(0)))
    )
    users_deg.orderBy(F.desc("roles_count"), "tenant_id", "label").select(
        "tenant_id", "id", "label", "roles_count", "outDegree", "inDegree"
    ).show(15, truncate=False)

    print("Top 10 ressources les plus accessibles (rôles pouvant y accéder) :")
    resource_roles = (
        clean_edges.filter(F.col("relationship") == "CAN_ACCESS")
        .groupBy(F.col("dst").alias("id")).agg(F.count("*").alias("roles_granting_access"))
    )
    resources_deg = (
        degrees.join(resource_roles, on="id", how="left")
        .filter(F.col("type") == "resource")
        .withColumn("roles_granting_access",
                    F.coalesce(F.col("roles_granting_access"), F.lit(0)))
    )
    resources_deg.orderBy(F.desc("roles_granting_access"), "tenant_id").select(
        "tenant_id", "id", "label", "roles_granting_access", "inDegree", "outDegree"
    ).show(15, truncate=False)

    # ------------------------------------------------------------------ PageRank / composantes GraphFrames
    t0 = time.time()
    pr_result = g.pageRank(resetProbability=0.15, maxIter=20)
    pagerank = pr_result.vertices.select(F.col("id"), F.col("pagerank").alias("pagerank_gf"))
    t_pagerank = time.time() - t0
    t0 = time.time()
    comp_gf = g.connectedComponents()
    t_cc = time.time() - t0
    print(f"\nGraphFrames pageRank : {t_pagerank:.2f}s | connectedComponents : {t_cc:.2f}s")
    print("Top 10 sommets par PageRank (GraphFrames) :")
    (pagerank.join(vertices.select("id", "tenant_id", "type", "label"), on="id")
     .orderBy(F.desc("pagerank_gf")).limit(10).show(truncate=False))

    # ------------------------------------------------------------------ 6) anomalies (seuils explicites)
    anomalies = []

    # (a) cumul de rôles
    high_roles = users_deg.filter(F.col("roles_count") >= MAX_ROLES_PER_USER)
    for r in high_roles.collect():
        anomalies.append({
            "tenant_id": r["tenant_id"], "anomaly_type": "HIGH_ROLE_COUNT",
            "entity_id": r["id"], "entity_type": "user",
            "metric": "roles_count", "metric_value": int(r["roles_count"]),
            "threshold": MAX_ROLES_PER_USER,
            "detail": f"utilisateur {r['label']} cumule {r['roles_count']} rôles "
                      f"(seuil >= {MAX_ROLES_PER_USER})",
        })

    # (b) concentration d'accès sur une ressource
    hot_res = resources_deg.filter(F.col("roles_granting_access") >= MAX_ROLE_ACCESS_RESOURCE)
    for r in hot_res.collect():
        anomalies.append({
            "tenant_id": r["tenant_id"], "anomaly_type": "ACCESS_CONCENTRATION",
            "entity_id": r["id"], "entity_type": "resource",
            "metric": "roles_granting_access", "metric_value": int(r["roles_granting_access"]),
            "threshold": MAX_ROLE_ACCESS_RESOURCE,
            "detail": f"ressource {r['label']} accessible via {r['roles_granting_access']} rôles "
                      f"(seuil >= {MAX_ROLE_ACCESS_RESOURCE})",
        })

    # (c) liens inter-tenant
    for r in edges_cross.collect():
        anomalies.append({
            "tenant_id": r["src_tenant_v"], "anomaly_type": "CROSS_TENANT_RELATION",
            "entity_id": r["src"], "entity_type": "edge",
            "metric": "cross_tenant_edges", "metric_value": 1,
            "threshold": 0,
            "detail": f"relation {r['relationship']} {r['src']} -> {r['dst']} "
                      f"entre tenants {r['src_tenant_v']} et {r['dst_tenant_v']} "
                      f"(autorisée={r['authorized']})",
        })

    # (d) attribution de rôle privilégié
    for role in PRIVILEGED_ROLES:
        grants = (clean_edges.filter(F.col("relationship") == "HAS_ROLE")
                  .filter(F.col("dst").endswith(f":role:{role}"))
                  .join(vertices.select(F.col("id").alias("src"), "tenant_id", "label"), on="src"))
        for r in grants.collect():
            anomalies.append({
                "tenant_id": r["tenant_id"], "anomaly_type": "PRIVILEGED_ROLE_GRANT",
                "entity_id": r["src"], "entity_type": "user",
                "metric": "privileged_role", "metric_value": 1, "threshold": 1,
                "detail": f"utilisateur {r['label']} possède le rôle privilégié {role}",
            })

    anomalies_schema = ["tenant_id", "anomaly_type", "entity_id", "entity_type",
                        "metric", "metric_value", "threshold", "detail"]
    anomalies_df = spark.createDataFrame(
        [tuple(a[c] for c in anomalies_schema) for a in anomalies],
        schema=anomalies_schema,
    )
    print("\n===== ANOMALIES DÉTECTÉES (seuils explicites) =====")
    print(f"Total : {anomalies_df.count()}")
    anomalies_df.groupBy("tenant_id", "anomaly_type").count().orderBy("tenant_id", "anomaly_type").show(truncate=False)
    anomalies_df.filter(F.col("anomaly_type") != "PRIVILEGED_ROLE_GRANT") \
        .orderBy("tenant_id", "anomaly_type").show(40, truncate=False)

    # ------------------------------------------------------------------ 7) exports Parquet (partitionnés par tenant)
    base = GOLD_BASE
    degrees_final = (
        degrees.join(user_roles, on="id", how="left")
        .join(resource_roles, on="id", how="left")
        .join(pagerank, on="id", how="left")
        .join(comp_gf.select("id", F.col("component").alias("component_gf")), on="id", how="left")
        .withColumn("roles_count", F.coalesce(F.col("roles_count"), F.lit(0)))
        .withColumn("roles_granting_access", F.coalesce(F.col("roles_granting_access"), F.lit(0)))
        .select("id", "tenant_id", "type", "label", "inDegree", "outDegree", "degree",
                "roles_count", "roles_granting_access", "pagerank_gf", "component_gf")
    )
    degrees_final.write.mode("overwrite").partitionBy("tenant_id").parquet(s3(f"{base}/degrees_graphframes"))
    motifs.write.mode("overwrite").partitionBy("tenant_id").parquet(s3(f"{base}/motifs_user_role_resource"))
    accessed_motifs.write.mode("overwrite").partitionBy("tenant_id").parquet(s3(f"{base}/motifs_user_accessed_resource"))
    anomalies_df.write.mode("overwrite").partitionBy("tenant_id").parquet(s3(f"{base}/anomalies"))

    per_tenant_summary = []
    for tenant_id, tenant_name in [(r["tenant_id"], r["tenant_name"])
                                   for r in vertices.select("tenant_id", "tenant_name").distinct().collect()]:
        per_tenant_summary.append({
            "tenant_id": tenant_id,
            "tenant_name": tenant_name,
            "n_vertices": vertices.filter(F.col("tenant_id") == tenant_id).count(),
            "n_users": vertices.filter((F.col("tenant_id") == tenant_id) & (F.col("type") == "user")).count(),
            "n_roles": vertices.filter((F.col("tenant_id") == tenant_id) & (F.col("type") == "role")).count(),
            "n_resources": vertices.filter((F.col("tenant_id") == tenant_id) & (F.col("type") == "resource")).count(),
            "n_edges_internal": clean_edges.join(
                vertices.select(F.col("id").alias("src"), F.col("tenant_id")), on="src"
            ).filter(F.col("tenant_id") == tenant_id).count(),
            "n_edges_cross_tenant": edges_cross.filter(F.col("src_tenant_v") == tenant_id).count(),
            "n_motifs_user_role_resource": motifs.filter(F.col("tenant_id") == tenant_id).count(),
            "n_anomalies": anomalies_df.filter(F.col("tenant_id") == tenant_id).count(),
        })
    summary_cols = ["tenant_id", "tenant_name", "n_vertices", "n_users", "n_roles",
                    "n_resources", "n_edges_internal", "n_edges_cross_tenant",
                    "n_motifs_user_role_resource", "n_anomalies"]
    summary_df = spark.createDataFrame(
        [tuple(r[c] for c in summary_cols) for r in per_tenant_summary],
        schema=summary_cols,
    )
    summary_df.write.mode("overwrite").parquet(s3(f"{base}/summary"))
    print("\n===== SYNTHÈSE PAR TENANT =====")
    summary_df.orderBy("tenant_id").show(truncate=False)

    # ------------------------------------------------------------------ 7b) visualisation d'un sous-graphe
    graphs_dir = Path(args.graphs_dir)
    graphs_dir.mkdir(parents=True, exist_ok=True)
    try:
        # Sous-graphe : tenant T1, 6 utilisateurs les plus chargés en rôles + leurs rôles + ressources
        top_users = [r["id"] for r in users_deg.filter(F.col("tenant_id") == "T1")
                     .orderBy(F.desc("roles_count"), "label").limit(6).collect()]
        sub_edges = (
            clean_edges.filter(F.col("relationship") == "HAS_ROLE")
            .filter(F.col("src").isin(top_users))
            .join(vertices.select(F.col("id").alias("dst"), F.col("label").alias("role_label")), on="dst")
            .select("src", "dst", "relationship")
            .collect()
        )
        role_ids = sorted({r["dst"] for r in sub_edges})
        res_edges = (
            clean_edges.filter(F.col("relationship") == "CAN_ACCESS")
            .filter(F.col("src").isin(role_ids))
            .collect()
        )
        labels = {r["id"]: r["label"] for r in vertices.filter(F.col("tenant_id") == "T1").collect()}
        G = nx.DiGraph()
        for r in sub_edges:
            G.add_edge(r["src"], r["dst"], rel="HAS_ROLE")
        for r in res_edges:
            G.add_edge(r["src"], r["dst"], rel="CAN_ACCESS")
        # On garde un sous-ensemble lisible de ressources
        keep = set(top_users) | set(role_ids) | {
            n for n in G.nodes if n not in top_users and n not in role_ids
        }
        G = G.subgraph(keep).copy()
        # limite les ressources affichées aux 12 plus connectées
        res_nodes = [n for n in G.nodes if ":resource:" in n]
        res_degree = {n: G.in_degree(n) for n in res_nodes}
        for n in sorted(res_nodes, key=lambda x: -res_degree[x])[12:]:
            G.remove_node(n)

        colors = []
        for n in G.nodes:
            if ":user:" in n:
                colors.append("#4C72B0")
            elif ":role:" in n:
                colors.append("#DD8452")
            else:
                colors.append("#55A868")
        plt.figure(figsize=(16, 11))
        pos = nx.spring_layout(G, k=0.55, seed=42, iterations=120)
        nx.draw_networkx_nodes(G, pos, node_color=colors, node_size=900, alpha=0.9)
        nx.draw_networkx_labels(
            G, pos, labels={n: labels.get(n, n.split(":")[-1]) for n in G.nodes},
            font_size=7,
        )
        has_role_edges = [(u, v) for u, v, d in G.edges(data=True) if d["rel"] == "HAS_ROLE"]
        can_access_edges = [(u, v) for u, v, d in G.edges(data=True) if d["rel"] == "CAN_ACCESS"]
        nx.draw_networkx_edges(G, pos, edgelist=has_role_edges, edge_color="#888888",
                               arrows=True, arrowstyle="-|>", width=1.2, node_size=900)
        nx.draw_networkx_edges(G, pos, edgelist=can_access_edges, edge_color="#C44E52",
                               style="dashed", arrows=True, arrowstyle="-|>", width=0.9, node_size=900)
        plt.title("Sous-graphe multi-tenant T1 (acme) — users (bleu), roles (orange), resources (vert)\n"
                  "gris = HAS_ROLE, rouge pointillé = CAN_ACCESS")
        plt.axis("off")
        plt.tight_layout()
        plt.savefig(graphs_dir / "subgraph_tenant_T1.svg", format="svg")
        plt.savefig(graphs_dir / "subgraph_tenant_T1.png", dpi=130)
        plt.close()
        print(f"Visualisation écrite : {graphs_dir / 'subgraph_tenant_T1.svg'} / .png "
              f"({G.number_of_nodes()} nœuds, {G.number_of_edges()} arêtes)")
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] Visualisation impossible : {exc}")

    # ------------------------------------------------------------------ evidence / timings
    total_elapsed = time.time() - t_start
    evidence = {
        "spark_version": spark.version,
        "vertices": vertices.count(),
        "edges": edges.count(),
        "vertices_by_tenant_type": [r.asDict() for r in v_by_tenant_type.collect()],
        "edges_by_tenant_relationship": [r.asDict() for r in e_by_tenant.collect()],
        "cross_tenant_edges": cross_count,
        "cross_tenant_examples": [r.asDict() for r in edges_cross.select(
            "src", "dst", "relationship", "src_tenant_v", "dst_tenant_v").limit(10).collect()],
        "motifs_user_role_resource": motifs_count,
        "motifs_by_tenant": [r.asDict() for r in motifs_by_tenant],
        "accessed_motifs": accessed_count,
        "timings_seconds": {
            "total": round(total_elapsed, 3),
            "motifs": round(t_motifs, 3),
            "accessed_motifs": round(t_accessed, 3),
            "degrees": round(t_degrees, 3),
            "pagerank_graphframes": round(t_pagerank, 3),
            "connected_components_graphframes": round(t_cc, 3),
        },
        "thresholds": {
            "MAX_ROLES_PER_USER": MAX_ROLES_PER_USER,
            "MAX_ROLE_ACCESS_RESOURCE": MAX_ROLE_ACCESS_RESOURCE,
            "PRIVILEGED_ROLES": PRIVILEGED_ROLES,
        },
        "anomalies_count": len(anomalies),
        "anomalies_by_type": {
            t: sum(1 for a in anomalies if a["anomaly_type"] == t)
            for t in sorted({a["anomaly_type"] for a in anomalies})
        },
        "summary_per_tenant": per_tenant_summary,
        "gold_outputs": {
            "degrees": s3(f"{base}/degrees_graphframes"),
            "motifs_user_role_resource": s3(f"{base}/motifs_user_role_resource"),
            "motifs_user_accessed_resource": s3(f"{base}/motifs_user_accessed_resource"),
            "anomalies": s3(f"{base}/anomalies"),
            "summary": s3(f"{base}/summary"),
        },
    }
    Path(args.evidence).parent.mkdir(parents=True, exist_ok=True)
    with open(args.evidence, "w", encoding="utf-8") as fh:
        json.dump(evidence, fh, ensure_ascii=False, indent=2, default=str)
    print(f"Evidence écrite : {args.evidence}")
    spark.stop()


if __name__ == "__main__":
    main()
