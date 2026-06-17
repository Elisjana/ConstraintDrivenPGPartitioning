package annotationModule

import org.apache.spark.sql.SparkSession
import org.neo4j.driver._
import scala.util.Try

object Main {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ConstraintDrivenPGPartitioningClusterMode")
      .config("spark.sql.shuffle.partitions", "128")
      .config("spark.scheduler.mode", "FAIR")   // allows concurrent Spark jobs (needed for parallel ingestion)
      // ── Heartbeat / network timeouts — prevent RpcTimeoutException during
      //    heavy STEP 3c joins that take longer than the default 10s heartbeat.
      .config("spark.executor.heartbeatInterval", "120s")
      .config("spark.network.timeout",            "600s")
      .config("spark.rpc.askTimeout",             "600s")
      .config("spark.rpc.lookupTimeout",          "600s")
      .getOrCreate()

    val conf = SemanticGroupAnnotation.conf

    val neo4jUri      = Try(conf.getString("neo4j.uri")).getOrElse("bolt://localhost:7687")
    val neo4jUser     = Try(conf.getString("neo4j.username")).getOrElse("neo4j")
    val neo4jPassword = Try(conf.getString("neo4j.password")).getOrElse("password")
    val dbName        = Try(conf.getString("neo4j.database")).getOrElse("neo4j")
    val constraintsP  = Try(conf.getString("paths.jsonConstraints"))
                          .orElse(Try(conf.getString("shiner.constraintsJsonl")))
                          .getOrElse("conf/constraints.json")

    println(s"[MAIN] Cluster: ${spark.sparkContext.master}")
    println(s"[MAIN] Neo4j:   $neo4jUri [$dbName]")

    val driver = GraphDatabase.driver(neo4jUri, AuthTokens.basic(neo4jUser, neo4jPassword))

    try {
      // Phase 1 — load nodes + edges into Spark RAM once
      val graph = SemanticGroupAnnotation.loadGraphToMemory(spark, driver, dbName)

      val constraints = SemanticGroupAnnotation.loadConstraints(constraintsP, dbName, echo = true)

      // Phase 2 — single broadcast-join across all 221 constraints simultaneously
      val (annotatedNodesDf, semanticRelsDf) =
        SemanticGroupAnnotation.computeAnnotations(spark, constraints, graph)

      // Phase 3 — await background props, enrich, write from Spark cache
      SemanticGroupAnnotation.exportData(spark, annotatedNodesDf, graph, semanticRelsDf)

      // Phase 4 — write annotation stats CSVs (reads the Phase 3 parquet)
      val statsDir    = s"${Try(conf.getString("paths.output")).getOrElse("./output")}/annotation-viz/stats"
      //val nodesParquet = s"${conf.getString("paths.nodesCsvPath")}_parquet"
      val nodesParquet = s"${conf.getString("paths.nodesParquetPath")}"
      AnnotationStatsExporter.run(spark, nodesParquet, statsDir)

      println("=" * 70)
      println("🏆 GRAPH PIPELINE EXECUTION SUMMARY")
      println("=" * 70)
      println(f"• Phase 1 (Graph Ingest):        ${SemanticGroupAnnotation.loadingTimeSecs}%.2fs")
      println(f"• Phase 2 (Semantic Group Annotation):     ${SemanticGroupAnnotation.annotationTimeSecs}%.2fs")
      println(f"• Phase 3 (Parquet Export):      ${SemanticGroupAnnotation.writingTimeSecs}%.2fs")
      val total = SemanticGroupAnnotation.loadingTimeSecs +
                  SemanticGroupAnnotation.annotationTimeSecs +
                  SemanticGroupAnnotation.writingTimeSecs
      println(f"• TOTAL:                         ${total}%.2fs")
      println("=" * 70)

    } catch {
      case e: Exception =>
        println(s"[FATAL ERROR] ${e.getMessage}")
        e.printStackTrace()
    } finally {
      driver.close()
      spark.stop()
      println("[MAIN] Done.")
    }
  }
}
