name := "graphx-analysis"
organization := "emsi.ebd"
version := "1.0"

scalaVersion := "2.12.18"

// Spark 3.5.3 : dépendances "provided" (fournies par l'image spark-submit)
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "3.5.3" % "provided",
  "org.apache.spark" %% "spark-sql" % "3.5.3" % "provided",
  "org.apache.spark" %% "spark-graphx" % "3.5.3" % "provided"
)

Compile / mainClass := Some("GraphXAnalysis")
