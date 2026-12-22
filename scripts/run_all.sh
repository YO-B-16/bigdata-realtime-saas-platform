#!/usr/bin/env bash
# Rejoue l'ensemble du projet (Parties 1 à 6) sur un environnement neuf.
# Durée estimée : ~15 minutes (dont ~7 min de streaming Partie 5).
# Prérequis : Docker Compose v2 ; lancer depuis la racine du dépôt.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

mkdir -p docs/evidence docs/graphs

echo "########## 0. Build + démarrage ##########"
docker compose build
docker compose up -d
sleep 20
bash scripts/bootstrap.sh
docker compose exec -T jupyter python scripts/generate_restaurants.py --out data/restaurants.json
docker compose exec -T jupyter python scripts/upload_to_minio.py data/restaurants.json bronze/reference/restaurants.json

echo "########## 1. Partie 1 — cluster ##########"
docker compose exec -T jupyter python scripts/01_cluster_info.py | tee docs/evidence/partie1_cluster.log
curl -fsS http://localhost:8081/json/ > docs/evidence/spark_master_ui.json

echo "########## 2. Partie 2 — RDD batch ##########"
docker compose exec -T jupyter python producer.py --mode file --n 50000 --out data/orders_history.jsonl
docker compose exec -T jupyter python scripts/upload_to_minio.py data/orders_history.jsonl bronze/history/orders_history.jsonl
docker compose exec -T jupyter python scripts/02_rdd_batch.py | tee docs/evidence/partie2_rdd.log

echo "########## 3. Partie 3 — DataFrames / SQL ##########"
docker compose exec -T jupyter python scripts/03_dataframes_sql.py | tee docs/evidence/partie3_dataframes.log

echo "########## 4. Partie 4 — Structured Streaming ##########"
docker compose exec -T -d jupyter bash -c \
  "nohup python producer.py --mode kafka --rate 20 --duration 200 > /home/jovyan/work/docs/evidence/partie4_producer.log 2>&1 &"
sleep 8
docker compose exec -T jupyter python scripts/04_streaming_kafka.py --duration 100 --trigger "5 seconds" \
  | tee docs/evidence/partie4_streaming.log
sleep 3

echo "########## 5. Partie 5 — pipeline de production ##########"
docker compose exec -T -d jupyter bash -c \
  "nohup python producer.py --mode kafka --rate 20 --duration 480 > /home/jovyan/work/docs/evidence/partie5_producer.log 2>&1 &"
sleep 6
# 7 min pour laisser les fenêtres 10 min / sessions (5 min d'inactivité) se fermer
docker compose exec -T jupyter python scripts/05_pipeline_production.py --duration 420 \
  > docs/evidence/partie5_pipeline.log 2>&1 || true
docker compose exec -T jupyter pkill -f "producer.py" 2>/dev/null || true
docker compose exec -T jupyter python scripts/05c_gold_report.py > docs/evidence/partie5_gold_report.log 2>&1

echo "########## 5.6. Reprise après arrêt ##########"
# Topic neuf pour un test propre (supprime l'historique des parties précédentes)
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic orders || true
sleep 4
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --topic orders --partitions 3 --replication-factor 1
docker compose exec -T minio sh -c 'mc alias set local http://localhost:9000 minioadmin minioadmin >/dev/null; mc rm -r --force local/lake/silver/resume_probe local/lake/checkpoints/p5_resume_probe >/dev/null 2>&1' || true
rm -f docs/evidence/partie5_resume.json

docker compose exec -T -d jupyter bash -c \
  "nohup python producer.py --mode kafka --rate 20 --duration 300 > /home/jovyan/work/docs/evidence/partie5_resume_producer.log 2>&1 &"
sleep 35
docker compose exec -T jupyter python scripts/05b_resume_probe.py --phase "avant_arret" --duration 35 \
  > docs/evidence/partie5_resume_phase1.log 2>&1
echo "    ... producteur seul pendant ~2 min (aucun consommateur) ..."
sleep 100
docker compose exec -T jupyter pkill -f "producer.py" 2>/dev/null || true
sleep 2
docker compose exec -T jupyter python scripts/05b_resume_probe.py --phase "apres_reprise" --duration 45 \
  > docs/evidence/partie5_resume_phase2.log 2>&1
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic orders \
  > docs/evidence/partie5_topic_offsets.txt 2>/dev/null || true
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --describe --topic orders > docs/evidence/partie5_kafka_topic.txt 2>&1 || true
{
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
    --describe --group ebd-p5-resume
} > docs/evidence/partie5_consumer_groups.txt 2>&1 || true

echo "########## 6. Partie 6 — graphes ##########"
docker compose exec -T jupyter python scripts/06_generate_graph_data.py | tee docs/evidence/partie6_generate_graph.log
docker compose exec -T jupyter python scripts/06_graphframes.py | tee docs/evidence/partie6_graphframes.log
bash scripts/06_run_graphx.sh | tee docs/evidence/partie6_graphx.log
docker compose exec -T jupyter python scripts/06_compare_graphx_graphframes.py | tee docs/evidence/partie6_comparison.log

echo "########## 7. Inventaire du lac ##########"
docker compose exec -T minio sh -c \
  'mc alias set local http://localhost:9000 minioadmin minioadmin >/dev/null; mc ls --recursive local/lake/' \
  > docs/evidence/mc_ls_recursive.txt

echo "########## Terminé — voir docs/evidence/ ##########"
