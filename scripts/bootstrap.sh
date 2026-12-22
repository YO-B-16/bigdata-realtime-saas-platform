#!/usr/bin/env bash
# Initialisation de l'environnement :
#   * attend que Kafka et MinIO soient prêts ;
#   * crée le topic `orders` (3 partitions, 1 réplica) ;
#   * crée le bucket `lake` dans MinIO et l'arborescence bronze/silver/gold/checkpoints ;
#   * vérifie que les 2 workers Spark sont enregistrés auprès du Master.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

KAFKA_TOPIC="${KAFKA_TOPIC:-orders}"
KAFKA_PARTITIONS="${KAFKA_PARTITIONS:-3}"
BUCKET="${MINIO_BUCKET:-lake}"

echo "==> Attente du broker Kafka..."
for i in $(seq 1 60); do
  if docker compose exec -T kafka /opt/kafka/bin/kafka-broker-api-versions.sh \
        --bootstrap-server kafka:9092 >/dev/null 2>&1; then break; fi
  sleep 2
done

echo "==> Création du topic ${KAFKA_TOPIC} (${KAFKA_PARTITIONS} partitions)"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create --if-not-exists \
  --topic "${KAFKA_TOPIC}" \
  --partitions "${KAFKA_PARTITIONS}" \
  --replication-factor 1

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --describe --topic "${KAFKA_TOPIC}"

echo "==> Attente de MinIO..."
for i in $(seq 1 60); do
  if curl -fsS http://localhost:9000/minio/health/live >/dev/null 2>&1; then break; fi
  sleep 2
done

echo "==> Création du bucket ${BUCKET} dans MinIO"
docker compose exec -T minio mc alias set local http://localhost:9000 minioadmin minioadmin >/dev/null
docker compose exec -T minio mc mb --ignore-existing "local/${BUCKET}"
for prefix in bronze/orders_raw bronze/history silver/orders_clean silver/orders_history \
              gold/kpi_city_10min checkpoints; do
  docker compose exec -T minio sh -c \
    "mc mb --ignore-existing local/${BUCKET}/${prefix} >/dev/null 2>&1 || true"
done
docker compose exec -T minio mc ls "local/${BUCKET}"

echo "==> Attente du Master Spark et des 2 workers..."
for i in $(seq 1 60); do
  workers=$(curl -fsS http://localhost:8081/json/ 2>/dev/null \
    | python3 -c 'import sys,json; d=json.load(sys.stdin); print(len(d.get("workers",[])))' 2>/dev/null || echo 0)
  if [ "${workers}" -ge 2 ]; then
    echo "    ${workers} workers actifs"
    break
  fi
  sleep 2
done
curl -fsS http://localhost:8081/json/ | python3 -c '
import sys, json
d = json.load(sys.stdin)
print("    Master:", d["url"], "status=", d["status"])
print("    Alives workers:", len(d.get("alives", [])), "/", len(d.get("workers", [])))
for w in d.get("workers", []):
    print("      -", w["id"], "cores=", w["cores"], "memory=", w.get("memory"), "state=", w["state"])
'

echo "==> Bootstrap terminé."
