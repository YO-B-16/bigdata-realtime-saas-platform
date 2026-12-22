#!/usr/bin/env python3
"""Partie 1 — Mise en place du cluster et positionnement.

Se connecte au Master Spark standalone (spark://spark-master:7077) et affiche :
  * version de Spark, master, appName, defaultParallelism ;
  * les executors enregistrés (2 workers) ;
  * un test distribué minimal (RDD parallélisé) pour prouver que le cluster exécute.
"""
import argparse
import sys
import time

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from common import get_spark, print_cluster_info, s3  # noqa: E402


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--hold", type=int, default=0,
                        help="secondes de maintien de l'application (UI Spark sur :4040)")
    args = parser.parse_args()

    spark = get_spark("EBD-Partie1-ClusterInfo")
    sc = spark.sparkContext
    print_cluster_info(spark)

    # Liste des workers enregistrés sur le Master (preuve que les 2 workers participent)
    import json as _json
    import urllib.request
    try:
        with urllib.request.urlopen("http://spark-master:8080/json/", timeout=10) as resp:
            master_json = _json.load(resp)
        workers = master_json.get("workers", [])
        print(f"Workers enregistrés : {len(workers)}")
        for w in workers:
            print(f"  - {w.get('id')}  host={w.get('host')}  cores={w.get('cores')}  "
                  f"memory={w.get('memory')}MB  state={w.get('state')}")
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] Lecture de l'API Master : {exc}")

    # Petit job distribué : somme des carrés de 1..N répartie sur les executors
    n = 1_000_000
    total = sc.parallelize(range(1, n + 1), 8).map(lambda x: x * x).sum()
    print(f"Job distribué : somme des carrés 1..{n} = {total:.0f} "
          f"(defaultParallelism={sc.defaultParallelism}, partitions={sc.defaultParallelism})")

    # Vérification de l'accès à MinIO (S3A) : le bucket doit exister
    try:
        hadoop_conf = sc._jsc.hadoopConfiguration()
        path = sc._jvm.org.apache.hadoop.fs.Path(s3("bronze/history"))
        fs = path.getFileSystem(hadoop_conf)
        print(f"MinIO S3A connecté  : {fs.getUri()}  bucket_exists={fs.exists(path)}")
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] Vérification S3A : {exc}")

    print("Partie 1 OK — 2 workers attendus sur http://localhost:8081")
    if args.hold:
        print(f"Maintien de l'application {args.hold}s (UI : http://localhost:4040)")
        time.sleep(args.hold)
    spark.stop()


if __name__ == "__main__":
    main()
