#!/usr/bin/env python3
"""Partie 6.1 — Génération du graphe multi-tenant utilisateurs–rôles–ressources.

Sommets  : users, roles, resources (avec tenant_id, type, identifiant stable `id`
           préfixé par le tenant pour exclure toute collision entre entreprises,
           et `vid` numérique Long unique pour GraphX).
Arêtes   : HAS_ROLE (user -> role), CAN_ACCESS (role -> resource),
           ACCESSED (user -> resource).

Des anomalies sont injectées volontairement pour tester les règles de détection :
  * utilisateurs cumulant un nombre inhabituel de rôles ;
  * ressource « sensible » accessible via un nombre inhabituel de rôles ;
  * quelques relations inter-tenant non autorisées (isolation à vérifier).

Sorties Parquet : s3a://lake/silver/graph/vertices et s3a://lake/silver/graph/edges
"""
import argparse
import random
import sys

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, IntegerType, LongType, StringType, StructField, StructType,
)

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from common import get_spark, print_cluster_info, s3  # noqa: E402

TENANTS = [
    ("T1", "acme"),
    ("T2", "globex"),
    ("T3", "initech"),
]

ROLES = [
    "viewer", "analyst", "editor", "billing", "support", "auditor",
    "admin", "super_admin",
]

RESOURCES = [
    "dashboard", "reports", "invoices", "billing_export", "customers",
    "users_admin", "api_keys", "audit_log", "settings", "exports",
    "orders", "payments", "refunds", "inventory", "catalog",
]

N_USERS = 40
N_RESOURCES = 30  # ressources par tenant (parmi RESOURCES + variantes)

VERTEX_SCHEMA = StructType([
    StructField("id", StringType(), False),
    StructField("vid", LongType(), False),
    StructField("tenant_id", StringType(), False),
    StructField("tenant_name", StringType(), False),
    StructField("type", StringType(), False),
    StructField("label", StringType(), False),
])

EDGE_SCHEMA = StructType([
    StructField("src", StringType(), False),
    StructField("dst", StringType(), False),
    StructField("relationship", StringType(), False),
    StructField("src_tenant", StringType(), False),
    StructField("dst_tenant", StringType(), False),
    StructField("authorized", BooleanType(), False),
    StructField("weight", IntegerType(), False),
])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, default=1234)
    args = parser.parse_args()

    spark = get_spark("EBD-Partie6-GenerateGraphData")
    print_cluster_info(spark)
    rng = random.Random(args.seed)

    vertices = []
    edges = []
    per_tenant = {}

    # ------------------------------------------------------------------ sommets
    for tenant_id, tenant_name in TENANTS:
        users = [f"u{i:03d}" for i in range(1, N_USERS + 1)]
        resources = []
        for i in range(1, N_RESOURCES + 1):
            base = RESOURCES[(i - 1) % len(RESOURCES)]
            resources.append(base if i <= len(RESOURCES) else f"{base}_{i}")

        for u in users:
            vertices.append({
                "id": f"{tenant_id}:user:{u}", "tenant_id": tenant_id,
                "tenant_name": tenant_name, "type": "user", "label": u,
            })
        for r in ROLES:
            vertices.append({
                "id": f"{tenant_id}:role:{r}", "tenant_id": tenant_id,
                "tenant_name": tenant_name, "type": "role", "label": r,
            })
        for res in resources:
            vertices.append({
                "id": f"{tenant_id}:resource:{res}", "tenant_id": tenant_id,
                "tenant_name": tenant_name, "type": "resource", "label": res,
            })
        per_tenant[tenant_id] = {"users": users, "resources": resources}

    # ------------------------------------------------------------------ arêtes CAN_ACCESS (role -> resource)
    # Chaque rôle a un périmètre de ressources ; `billing_export` est volontairement
    # très partagée (concentration d'accès).
    for tenant_id, _ in TENANTS:
        resources = per_tenant[tenant_id]["resources"]
        for role in ROLES:
            if role == "viewer":
                targets = ["dashboard", "reports", "catalog"]
            elif role == "analyst":
                targets = ["dashboard", "reports", "exports", "orders", "inventory"]
            elif role == "editor":
                targets = ["catalog", "inventory", "orders"]
            elif role == "billing":
                targets = ["invoices", "payments", "refunds", "billing_export"]
            elif role == "support":
                targets = ["customers", "orders", "refunds"]
            elif role == "auditor":
                targets = ["audit_log", "reports", "billing_export"]
            elif role == "admin":
                targets = ["users_admin", "settings", "api_keys", "audit_log",
                           "billing_export", "exports"]
            else:  # super_admin
                targets = ["users_admin", "settings", "api_keys", "audit_log",
                           "billing_export", "exports", "payments", "customers"]
            for t in targets:
                if t in resources:
                    edges.append({
                        "src": f"{tenant_id}:role:{role}",
                        "dst": f"{tenant_id}:resource:{t}",
                        "relationship": "CAN_ACCESS",
                        "src_tenant": tenant_id, "dst_tenant": tenant_id,
                        "authorized": True, "weight": 1,
                    })

    # ------------------------------------------------------------------ arêtes HAS_ROLE (user -> role)
    for tenant_id, _ in TENANTS:
        users = per_tenant[tenant_id]["users"]
        role_assign = {}
        for u in users:
            # distribution normale : 1 à 2 rôles
            n = rng.choices([1, 2], weights=[0.7, 0.3])[0]
            chosen = rng.sample([r for r in ROLES if r != "super_admin"], n)
            role_assign[u] = chosen
        # anomalie 1 : 3 utilisateurs cumulent 5 rôles (seuil d'alerte = 4)
        for u in rng.sample(users, 3):
            extra = [r for r in ROLES if r != "super_admin" and r not in role_assign[u]]
            role_assign[u] = role_assign[u] + rng.sample(extra, 5 - len(role_assign[u]))
        # anomalie 2 : 1 utilisateur reçoit tous les rôles y compris super_admin
        power_user = users[0]
        role_assign[power_user] = list(ROLES)
        # anomalies 3 : quelques utilisateurs reçoivent super_admin (rôle très privilégié)
        for u in rng.sample(users[1:], 2):
            if "super_admin" not in role_assign[u]:
                role_assign[u].append("super_admin")
        for u, roles in role_assign.items():
            for r in set(roles):
                edges.append({
                    "src": f"{tenant_id}:user:{u}",
                    "dst": f"{tenant_id}:role:{r}",
                    "relationship": "HAS_ROLE",
                    "src_tenant": tenant_id, "dst_tenant": tenant_id,
                    "authorized": True, "weight": 1,
                })

    # ------------------------------------------------------------------ arêtes ACCESSED (user -> resource)
    # Un utilisateur accède aux ressources autorisées par ses rôles (échantillon).
    access_by_role = {}
    for e in edges:
        if e["relationship"] == "CAN_ACCESS":
            access_by_role.setdefault(e["src"], set()).add(e["dst"])
    role_edges = {}
    for e in edges:
        if e["relationship"] == "HAS_ROLE":
            role_edges.setdefault(e["src"], []).append(e["dst"])
    for user_src, roles in role_edges.items():
        allowed = set()
        for r in roles:
            allowed |= access_by_role.get(r, set())
        allowed = sorted(allowed)
        if not allowed:
            continue
        k = min(len(allowed), rng.randint(1, 5))
        for res in rng.sample(allowed, k):
            edges.append({
                "src": user_src, "dst": res,
                "relationship": "ACCESSED",
                "src_tenant": user_src.split(":")[0],
                "dst_tenant": res.split(":")[0],
                "authorized": True,
                "weight": rng.randint(1, 40),
            })

    # ------------------------------------------------------------------ anomalies d'isolation : liens inter-tenant
    cross_tenant_edges = [
        ("T1:user:u007", "T2:role:admin", "HAS_ROLE"),
        ("T2:user:u013", "T3:resource:invoices", "ACCESSED"),
        ("T3:role:admin", "T1:resource:exports", "CAN_ACCESS"),
        ("T3:user:u021", "T1:resource:billing_export", "ACCESSED"),
    ]
    for src, dst, rel in cross_tenant_edges:
        edges.append({
            "src": src, "dst": dst, "relationship": rel,
            "src_tenant": src.split(":")[0], "dst_tenant": dst.split(":")[0],
            "authorized": False, "weight": 1,
        })

    # ------------------------------------------------------------------ vid numérique unique (Long)
    vertices.sort(key=lambda v: (v["tenant_id"], v["type"], v["id"]))
    for idx, v in enumerate(vertices):
        v["vid"] = idx

    vertices_df = spark.createDataFrame(vertices, schema=VERTEX_SCHEMA)
    edges_df = spark.createDataFrame(edges, schema=EDGE_SCHEMA)

    v_path = s3("silver/graph/vertices")
    e_path = s3("silver/graph/edges")
    vertices_df.write.mode("overwrite").parquet(v_path)
    edges_df.write.mode("overwrite").parquet(e_path)

    print("\n===== GRAPHE MULTI-TENANT GÉNÉRÉ =====")
    print(f"vertices : {vertices_df.count()}  -> {v_path}")
    vertices_df.groupBy("tenant_id", "type").count().orderBy("tenant_id", "type").show()
    print(f"edges    : {edges_df.count()}  -> {e_path}")
    edges_df.groupBy("src_tenant", "relationship").count().orderBy("src_tenant", "relationship").show()
    print("Arêtes inter-tenant (anomalies injectées) :")
    (edges_df.filter(F.col("src_tenant") != F.col("dst_tenant"))
     .select("src", "dst", "relationship", "src_tenant", "dst_tenant")
     .show(truncate=False))
    spark.stop()


if __name__ == "__main__":
    main()
