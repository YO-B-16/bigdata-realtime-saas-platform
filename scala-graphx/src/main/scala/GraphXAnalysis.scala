import java.io.PrintWriter

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/**
 * Partie 6.4 — Analyse du graphe multi-tenant avec GraphX (API Scala / RDD).
 *
 *  - lit les tables Parquet `silver/graph/vertices` et `silver/graph/edges` ;
 *  - associe à chaque sommet un VertexId numérique unique (Long) : colonne `vid` ;
 *  - construit un Graph(verticesRDD, edgesRDD) par tenant (les arêtes inter-tenant
 *    sont exclues du graphe interne, mais listées pour le contrôle d'isolation) ;
 *  - calcule degrees, connectedComponents et pageRank sur chaque graphe de tenant ;
 *  - écrit les métriques en Parquet dans `gold/graph_analysis/graphx/` partitionné
 *    par tenant, et un fichier de synthèse/timings JSON pour la comparaison.
 *
 * Lancement :
 *   spark-submit --master spark://spark-master:7077 --class GraphXAnalysis \
 *       --conf spark.driver.host=jupyter target/graphx-analysis.jar
 */
object GraphXAnalysis {

  case class VAttr(id: String, tenant: String, vtype: String, label: String)

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("EBD-Partie6-GraphX").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    // --- Configuration S3A / MinIO ---
    val hconf = spark.sparkContext.hadoopConfiguration
    hconf.set("fs.s3a.endpoint", sys.env.getOrElse("MINIO_ENDPOINT", "http://minio:9000"))
    hconf.set("fs.s3a.access.key", sys.env.getOrElse("MINIO_ACCESS_KEY", "minioadmin"))
    hconf.set("fs.s3a.secret.key", sys.env.getOrElse("MINIO_SECRET_KEY", "minioadmin"))
    hconf.set("fs.s3a.path.style.access", "true")
    hconf.set("fs.s3a.connection.ssl.enabled", "false")
    hconf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    hconf.set("fs.s3a.aws.credentials.provider",
      "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")

    val lake = sys.env.getOrElse("LAKE_BASE", "s3a://lake")
    val evidencePath = sys.env.getOrElse("GRAPHX_EVIDENCE", "docs/evidence/partie6_graphx.json")

    val sc = spark.sparkContext
    println("=" * 70)
    println(s"Spark version : ${spark.version}")
    println(s"Master        : ${sc.master}")
    println(s"AppName       : ${sc.appName}")
    println(s"defaultParallelism : ${sc.defaultParallelism}")
    println("=" * 70)

    val verticesDF = spark.read.parquet(s"$lake/silver/graph/vertices")
    val edgesDF = spark.read.parquet(s"$lake/silver/graph/edges")

    val nVertices = verticesDF.count()
    val nEdges = edgesDF.count()
    println(s"vertices=$nVertices edges=$nEdges")

    // ------------------------------------------------------------------ RDD sommets / arêtes
    // VertexId = `vid` (Long unique, généré dans 06_generate_graph_data.py et ordonné par id)
    val vertexRDD: RDD[(VertexId, VAttr)] = verticesDF
      .select(col("vid"), col("id"), col("tenant_id"), col("type"), col("label"))
      .rdd
      .map { r =>
        (r.getLong(0), VAttr(r.getString(1), r.getString(2), r.getString(3), r.getString(4)))
      }

    // Arêtes avec VertexId numériques : jointure sur les identifiants stables
    val edgesWithVid = edgesDF
      .join(verticesDF.select(col("id").as("src"), col("vid").as("src_vid")), Seq("src"), "left")
      .join(verticesDF.select(col("id").as("dst"), col("vid").as("dst_vid")), Seq("dst"), "left")

    val crossTenantDF = edgesWithVid.filter(col("src_tenant") =!= col("dst_tenant"))
    println(s"Arêtes inter-tenant (exclues des graphes par tenant) : ${crossTenantDF.count()}")
    crossTenantDF.select("src", "dst", "relationship", "src_tenant", "dst_tenant").show(20, truncate = false)

    val edgeRDD: RDD[Edge[String]] = edgesWithVid
      .select(col("src_vid"), col("dst_vid"), col("relationship"))
      .rdd
      .map(r => Edge(r.getLong(0), r.getLong(1), r.getString(2)))

    // ------------------------------------------------------------------ graphe par tenant
    val tenants = verticesDF.select("tenant_id").distinct().orderBy("tenant_id")
      .as[String].collect()
    println(s"Tenants : ${tenants.mkString(", ")}")

    val allMetrics = scala.collection.mutable.ArrayBuffer.empty[Row]
    val summaryLines = scala.collection.mutable.ArrayBuffer.empty[String]
    val summaryRows = scala.collection.mutable.ArrayBuffer.empty[(String, Long, Long, Long, Double, Double)]
    var totalSeconds = 0.0

    for (tenant <- tenants) {
      val t0 = System.nanoTime()

      val vSub = verticesDF.filter(col("tenant_id") === tenant)
        .select(col("vid"), col("id"), col("tenant_id"), col("type"), col("label"))
      val vSubRDD: RDD[(VertexId, VAttr)] = vSub.rdd.map { r =>
        (r.getLong(0), VAttr(r.getString(1), r.getString(2), r.getString(3), r.getString(4)))
      }
      val tenantVids = sc.broadcast(vSub.select(col("vid")).as[Long].collect().toSet)
      val eSubRDD = edgeRDD.filter { e =>
        tenantVids.value.contains(e.srcId) && tenantVids.value.contains(e.dstId)
      }

      // Construction du graphe GraphX du tenant
      val graph: Graph[VAttr, String] = Graph(vSubRDD, eSubRDD).persist()
      val nv = graph.numVertices
      val ne = graph.numEdges

      // Algorithmes GraphX : degrees (in/out/total), connectedComponents, pageRank
      val degreesRDD = graph.degrees
      val inDegreesRDD = graph.inDegrees
      val outDegreesRDD = graph.outDegrees
      val componentsRDD = graph.connectedComponents().vertices // (vid, componentId)
      // pageRank(tol, resetProb) : version à convergence (tol=1e-4, resetProb=0.15)
      val pagerankRDD = graph.pageRank(0.0001, 0.15).vertices   // (vid, pagerank)

      // Assemblage des métriques par sommet. On part de TOUS les sommets (vSubRDD) :
      // GraphX n'inclut pas les sommets isolés (degré 0) dans degrees/connectedComponents,
      // on leur attribue donc degré 0, composante = leur propre VertexId et pagerank 0.0.
      val metricsRDD: RDD[Row] = vSubRDD
        .leftOuterJoin(degreesRDD)
        .leftOuterJoin(inDegreesRDD)
        .leftOuterJoin(outDegreesRDD)
        .leftOuterJoin(componentsRDD)
        .leftOuterJoin(pagerankRDD)
        .map { case (vid, (((((attr, dOpt), inOpt), outOpt), cOpt), prOpt)) =>
          Row(
            attr.tenant, attr.id, vid, attr.vtype, attr.label,
            dOpt.getOrElse(0), inOpt.getOrElse(0), outOpt.getOrElse(0),
            cOpt.getOrElse(vid), prOpt.getOrElse(0.0)
          )
        }
      allMetrics ++= metricsRDD.collect()

      val degSum = degreesRDD.map { case (_, d) => d.toLong }.sum()
      val nComponents = metricsRDD.map(_.getLong(8)).distinct().count()
      val maxRank = pagerankRDD.map { case (_, p) => p }.max()

      val elapsed = (System.nanoTime() - t0) / 1e9
      totalSeconds += elapsed
      summaryRows += ((tenant, nv, ne, nComponents, maxRank, elapsed))
      val rankStr = "%.4f".format(maxRank)
      val elapsedStr = "%.2f".format(elapsed)
      summaryLines += s"  tenant=$tenant vertices=$nv edges=$ne components=$nComponents " +
        s"sumDegrees=$degSum maxPageRank=$rankStr (${elapsedStr}s)"

      println(s"[$tenant] GraphX terminé en ${elapsedStr}s : vertices=$nv, edges=$ne, " +
        s"components=$nComponents, sum(degrees)=$degSum, max(pagerank)=$rankStr")

      graph.unpersist()
      tenantVids.unpersist()
    }

    // ------------------------------------------------------------------ écriture Parquet Gold
    val metricsSchema = StructType(Seq(
      StructField("tenant_id", StringType, nullable = false),
      StructField("id", StringType, nullable = false),
      StructField("vid", LongType, nullable = false),
      StructField("vtype", StringType, nullable = false),
      StructField("label", StringType, nullable = false),
      StructField("degree", IntegerType, nullable = false),
      StructField("inDegree", IntegerType, nullable = false),
      StructField("outDegree", IntegerType, nullable = false),
      StructField("component", LongType, nullable = false),
      StructField("pagerank", DoubleType, nullable = false)
    ))
    val metricsDF = spark.createDataFrame(sc.parallelize(allMetrics.toSeq, tenants.length), metricsSchema)
    val outPath = s"$lake/gold/graph_analysis/graphx/degrees"
    metricsDF.write.mode("overwrite").partitionBy("tenant_id").parquet(outPath)
    println(s"Métriques GraphX écrites : $outPath (${metricsDF.count()} lignes)")

    val summarySchema = StructType(Seq(
      StructField("tenant_id", StringType, nullable = false),
      StructField("n_vertices", LongType, nullable = false),
      StructField("n_edges", LongType, nullable = false),
      StructField("n_components", LongType, nullable = false),
      StructField("max_pagerank", DoubleType, nullable = false),
      StructField("elapsed_seconds", DoubleType, nullable = false)
    ))
    val summaryDF = spark.createDataFrame(
      sc.parallelize(summaryRows.toSeq, 1).map { case (t, nv, ne, nc, mr, el) =>
        Row(t, nv, ne, nc, mr, el)
      }, summarySchema)
    summaryDF.write.mode("overwrite").parquet(s"$lake/gold/graph_analysis/graphx/tenant_summary")

    println("\n===== SYNTHÈSE GRAPHX PAR TENANT =====")
    summaryDF.orderBy("tenant_id").show(false)
    println("\n===== TOP 10 PAGERANK (tous tenants) =====")
    metricsDF.orderBy(desc("pagerank")).select("tenant_id", "id", "vtype", "degree", "pagerank")
      .show(10, truncate = false)
    println("\n===== COMPOSANTES CONNEXES (exemple) =====")
    metricsDF.groupBy("tenant_id", "component").count().orderBy(col("tenant_id"), desc("count"))
      .show(15, truncate = false)

    // ------------------------------------------------------------------ evidence JSON
    val json =
      s"""{
         |  "spark_version": "${spark.version}",
         |  "master": "${sc.master}",
         |  "vertices": $nVertices,
         |  "edges": $nEdges,
         |  "tenants": [${tenants.map(t => s""""$t"""").mkString(", ")}],
         |  "kpis": [
         |${summaryRows.map { case (t, nv, ne, nc, mr, el) =>
        s"""    {"tenant_id": "$t", "n_vertices": $nv, "n_edges": $ne, "n_components": $nc, "max_pagerank": $mr, "elapsed_seconds": $el}"""
      }.mkString(",\n")}
         |  ],
         |  "total_elapsed_seconds": $totalSeconds,
         |  "output": "$outPath"
         |}
         |""".stripMargin
    val pw = new PrintWriter(evidencePath)
    try { pw.write(json) } finally { pw.close() }
    println(s"Evidence écrite : $evidencePath")

    spark.stop()
  }
}
