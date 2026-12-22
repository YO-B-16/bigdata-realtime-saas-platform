#!/usr/bin/env bash
# Script exécuté À L'INTÉRIEUR du conteneur Jupyter (monté dans /home/jovyan/work).
# Compile GraphXAnalysis.scala avec le compilateur Scala embarqué dans Spark,
# construit le jar (le JRE de l'image ne fournit pas la commande `jar`, on utilise
# zipfile de Python) puis lance spark-submit.
set -euo pipefail

cd /home/jovyan/work/scala-graphx
mkdir -p target/classes
rm -rf target/classes/*

echo "==> Compilation Scala (scalac embarqué dans Spark)"
java -cp "/usr/local/spark/jars/*" scala.tools.nsc.Main \
  -classpath "/usr/local/spark/jars/*" \
  -d target/classes \
  src/main/scala/GraphXAnalysis.scala

echo "==> Construction du jar"
python3 - <<'PY'
import os
import zipfile

out = "target/graphx-analysis.jar"
with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as zf:
    for root, _, files in os.walk("target/classes"):
        for name in files:
            path = os.path.join(root, name)
            zf.write(path, os.path.relpath(path, "target/classes"))
print("jar créé :", out)
PY
ls -la target/graphx-analysis.jar

echo "==> spark-submit GraphXAnalysis"
export GRAPHX_EVIDENCE="${GRAPHX_EVIDENCE:-/home/jovyan/work/docs/evidence/partie6_graphx.json}"
spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.driver.host=jupyter \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.driver.memory=1g \
  --class GraphXAnalysis \
  target/graphx-analysis.jar
