# Plateforme Big Data temps réel pour un SaaS multi-tenant

**Kafka · Spark 3.5 (RDD, SQL, Structured Streaming) · Delta Lake · MinIO · GraphFrames · GraphX (Scala) · Docker**

Projet académique réalisé à l'EMSI (5ᵉ année, module *Écosystème Big Data*).
L'objectif est de construire une plateforme analytique presque temps réel pour un SaaS
multi-tenant, sans charger la base transactionnelle du SaaS : les événements de commandes
passent par Kafka, sont traités par Spark et rangés dans un data lake Bronze / Silver / Gold
sur MinIO. Une seconde partie analyse un graphe utilisateurs → rôles → ressources pour
détecter des anomalies de droits entre tenants.

![Architecture](docs/images/architecture.png)

> Le SaaS et le tableau de bord Next.js du schéma sont le contexte du sujet : ils ne font pas
> partie de ce dépôt. Les événements sont simulés par `producer.py`.

## Ce que fait le projet

| Étape | Script | Ce qui est fait |
|---|---|---|
| Cluster | `scripts/01_cluster_info.py` | Spark standalone (1 master, 2 workers), vérification du cluster et de l'accès S3A à MinIO |
| Batch RDD | `scripts/02_rdd_batch.py` | CA et panier moyen par ville, top 5 restaurants, lineage, stages et shuffle (API REST de la Spark UI) |
| Spark SQL | `scripts/03_dataframes_sql.py` | Schémas explicites, jointure avec le référentiel restaurants, UDF vs `when/otherwise`, Parquet partitionné, `explain(True)`, benchmark RDD / DataFrame / SQL |
| Streaming | `scripts/04_streaming_kafka.py` | Structured Streaming depuis Kafka, couche Bronze JSON, watermark de 10 min, analyse des événements en retard |
| Pipeline | `scripts/05_pipeline_production.py` | Dédoublonnage + watermark, jointure stream-static, Silver Parquet, KPI Gold en Delta Lake (fenêtres tumbling, glissante et session) via `MERGE` idempotent |
| Reprise | `scripts/05b_resume_probe.py`, `05c_gold_report.py` | Arrêt / redémarrage sur le même checkpoint, comparaison des offsets, `DESCRIBE HISTORY` des tables Delta |
| Graphes | `scripts/06_*.py`, `scala-graphx/` | Graphe multi-tenant synthétique, motifs, degrés, PageRank, composantes connexes et règles d'anomalies avec GraphFrames (PySpark), puis même analyse en GraphX (Scala) et comparaison des deux |

![Pipeline](docs/images/pipeline_flow.png)

## Stack technique

| Composant | Version |
|---|---|
| Apache Spark | 3.5.3 (Scala 2.12, Java 17) |
| Apache Kafka | 3.8.0 en mode KRaft (sans ZooKeeper) |
| Delta Lake | 3.2.0 |
| GraphFrames | 0.12.3 |
| MinIO | stockage objet compatible S3 (accès Spark via `hadoop-aws` / S3A) |
| Python | 3.11 : `pyspark`, `kafka-python`, `boto3`, `networkx`, `matplotlib` |
| Orchestration | Docker Compose (Kafka, Spark master + 2 workers, MinIO, JupyterLab comme driver) |

Tous les jars (Delta, GraphFrames, connecteur Kafka, S3A) sont intégrés à l'image
`docker/spark/Dockerfile`, donc le driver et les executors utilisent exactement les mêmes.

## Arborescence

```
docker-compose.yml            Kafka, Spark master + 2 workers, MinIO, JupyterLab
docker/spark/Dockerfile       image Spark 3.5.3 + Delta + GraphFrames + Kafka + S3A
producer.py                   générateur d'événements (fichier ou Kafka, ~5 % de retards, ~2 % de doublons)
data/restaurants.json         référentiel statique de 200 restaurants (JSON Lines)
scripts/                      jobs PySpark 01 à 06, scripts d'initialisation et run_all.sh
scala-graphx/                 job GraphX en Scala (build.sbt + GraphXAnalysis.scala)
docs/images/                  schémas, figures et captures des interfaces
```

## Lancer le projet

Prérequis : Docker avec Compose v2, environ 10 Go de disque et 8 Go de RAM libres.

```bash
# 1) Construire l'image Spark et démarrer les services
docker compose build
docker compose up -d

# 2) Créer le topic orders (3 partitions) et le bucket lake
bash scripts/bootstrap.sh

# 3) Générer le référentiel restaurants et l'historique de commandes
docker compose exec -T jupyter python scripts/generate_restaurants.py --out data/restaurants.json
docker compose exec -T jupyter python scripts/upload_to_minio.py data/restaurants.json bronze/reference/restaurants.json
docker compose exec -T jupyter python producer.py --mode file --n 50000 --out data/orders_history.jsonl
docker compose exec -T jupyter python scripts/upload_to_minio.py data/orders_history.jsonl bronze/history/orders_history.jsonl

# 4) Batch
docker compose exec -T jupyter python scripts/01_cluster_info.py
docker compose exec -T jupyter python scripts/02_rdd_batch.py
docker compose exec -T jupyter python scripts/03_dataframes_sql.py

# 5) Streaming : producteur temps réel puis pipeline
docker compose exec -T -d jupyter python producer.py --mode kafka --rate 20 --duration 900
docker compose exec -T jupyter python scripts/04_streaming_kafka.py --duration 100 --trigger "5 seconds"
docker compose exec -T jupyter python scripts/05_pipeline_production.py --duration 420
docker compose exec -T jupyter python scripts/05c_gold_report.py

# 6) Graphes
docker compose exec -T jupyter python scripts/06_generate_graph_data.py
docker compose exec -T jupyter python scripts/06_graphframes.py
bash scripts/06_run_graphx.sh
docker compose exec -T jupyter python scripts/06_compare_graphx_graphframes.py
```

`scripts/run_all.sh` enchaîne toutes ces étapes sur un environnement neuf.

Interfaces : Spark Master sur http://localhost:8081, Spark UI du driver sur http://localhost:4040
pendant un job, console MinIO sur http://localhost:9001, JupyterLab sur http://localhost:8888.

> Les identifiants présents dans `docker-compose.yml` (MinIO `minioadmin`, jeton Jupyter `bigdata`)
> sont des valeurs par défaut pour un environnement local. Ils sont à remplacer avant toute
> exposition sur un réseau.

Arrêt : `docker compose down` (ajouter `-v` pour supprimer aussi les volumes Kafka et MinIO).

## Résultats obtenus

Mesures relevées lors de nos exécutions locales (cluster de 2 workers × 2 cœurs, données synthétiques).

**Batch (51 000 événements, dont ~2 % de doublons injectés)**
- CA par ville identique entre l'API RDD, l'API DataFrame et Spark SQL.
- Jointure commandes ⋈ restaurants exécutée en `BroadcastHashJoin` (référentiel de 200 lignes diffusé).
- UDF Python 1,40 fois plus lente que l'expression native `when/otherwise` (0,393 s contre 0,281 s, médiane de 3 exécutions).

![Benchmarks](docs/images/benchmarks.png)

**Streaming et pipeline**
- Watermark de 10 minutes : 82 événements trop tardifs écartés et 118 retards tolérés sur 21 micro-batches.
- Doublons supprimés par `dropDuplicates(order_id, status)` sous watermark : 0 doublon dans la couche Silver.
- KPI Gold en Delta Lake : fenêtres tumbling de 10 min, glissantes 10 min / 5 min et sessions par livreur ; historique transactionnel visible avec `DESCRIBE HISTORY`.
- Test de reprise : après un arrêt d'environ 2 minutes, la requête redémarre sur son checkpoint et les offsets du checkpoint égalent les offsets de fin du topic, sans perte ni doublon.

![Streaming UI](docs/images/spark_streaming_ui.png)

**Graphes (3 tenants, 234 sommets, 670 arêtes)**
- 857 chemins utilisateur → rôle → ressource trouvés par motifs GraphFrames.
- 28 anomalies détectées avec des seuils explicites (rôles trop nombreux, rôle privilégié, relation inter-tenant, ressource trop exposée), dont les 4 relations inter-tenant injectées.
- GraphFrames et GraphX donnent les mêmes degrés et les mêmes composantes connexes ; corrélation de Spearman des PageRank égale à 1,0.

![Sous-graphe du tenant T1](docs/images/subgraph_tenant_T1.png)

## Limites

- Données entièrement synthétiques, générées par `producer.py` et `06_generate_graph_data.py`.
- Cluster local de petite taille : les temps mesurés comparent des approches, ils ne mesurent pas une montée en charge.
- Les seuils d'anomalies sont fixés à la main ; une alerte de centralité reste un signal à vérifier, pas une preuve d'accès frauduleux.
