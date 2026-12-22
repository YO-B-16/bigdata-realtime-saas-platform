#!/usr/bin/env bash
# Partie 6.4 — Compilation et lancement du job GraphX (Scala) dans le conteneur Jupyter.
#
# La compilation utilise le compilateur Scala embarqué dans Spark
# ($SPARK_HOME/jars/scala-compiler-2.12.18.jar) : aucune dépendance réseau n'est requise.
# Le fichier scala-graphx/build.sbt est fourni pour un build sbt classique
# (`sbt package` -> target/scala-2.12/graphx-analysis_2.12-1.0.jar).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

chmod +x scripts/06_run_graphx_inner.sh
docker compose exec -T \
  -e GRAPHX_EVIDENCE=/home/jovyan/work/docs/evidence/partie6_graphx.json \
  jupyter bash /home/jovyan/work/scripts/06_run_graphx_inner.sh
