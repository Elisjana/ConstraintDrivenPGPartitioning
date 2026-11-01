package annotationModule

import org.apache.spark.sql.SparkSession
import org.neo4j.driver._
import scala.util.Try



object Main {

  def main(args: Array[String]): Unit = {

        val spark = SparkSession.builder()
              .appName("ConstraintDrivenPGPartitioningClusterMode")
              .config("spark.sql.shuffle.partitions", "128")
              .config("spark.scheduler.mode", "FAIR")  
              .config("spark.executor.heartbeatInterval", "120s")
              .config("spark.network.timeout",            "600s")
              .config("spark.rpc.askTimeout",             "600s")
              .config("spark.rpc.lookupTimeout",          "600s")
              .getOrCreate()


        val conf = SemanticGroupAnnotation.conf
        val neo4jUri      = Try(conf.getString("neo4j.uri")).getOrElse("bolt://localhost:7687")
        val neo4jUser     = Try(conf.getString("neo4j.user")).getOrElse("neo4j")
        val neo4jPassword = Try(conf.getString("neo4j.pass")).getOrElse("password")
        val dbName        = Try(conf.getString("neo4j.database")).getOrElse("neo4j")
        val constraintsP  = Try(conf.getString("paths.jsonConstraints")).orElse(Try(conf.getString("shiner.constraintsJsonl"))).getOrElse("conf/constraints.json")
        val activeDataset = Try(conf.getString("activeDataset")).getOrElse("LDBC")


        println(s"[MAIN] Cluster:     ${spark.sparkContext.master}")
        println(s"[MAIN] Neo4j:       $neo4jUri [$dbName]")
        println(s"[MAIN] Dataset:     $activeDataset")
        println(s"[MAIN] Constraints: $constraintsP")

        val driver = GraphDatabase.driver(neo4jUri, AuthTokens.basic(neo4jUser, neo4jPassword))

    try {

          val graph = SemanticGroupAnnotation.loadGraphToMemory(spark, driver, dbName)
          val constraints = SemanticGroupAnnotation.loadConstraints(constraintsP, dbName, echo = true)

          val annotationMode = Try(conf.getString("annotation.mode")).getOrElse("semantic")
          println(s"[MAIN] Annotation mode: $annotationMode")
          if (annotationMode == "match") {
                val (annotatedNodesDf, weightedGraph, groupRelsDf) = MatchDrivenAnnotation.run(spark, constraints, graph)
                SemanticGroupAnnotation.exportData(spark, annotatedNodesDf, weightedGraph, groupRelsDf)
          } else {
                val (annotatedNodesDf, semanticRelsDf) = SemanticGroupAnnotation.computeAnnotations(spark, constraints, graph)
                SemanticGroupAnnotation.exportData(spark, annotatedNodesDf, graph, semanticRelsDf)
          }

          val statsDir    = s"${Try(conf.getString("paths.output")).getOrElse("./output")}/annotation-viz/stats"
          val nodesParquet = s"${conf.getString("paths.nodesParquetPath")}"


          AnnotationStatsExporter.run(spark, nodesParquet, statsDir)

          println("=" * 70)
          println("GRAPH PIPELINE EXECUTION SUMMARY")
          println("=" * 70)
          println(f"• Phase 1 (Graph Ingest): ${SemanticGroupAnnotation.loadingTimeSecs}%.2fs")
          println(f"• Phase 2 (Semantic Group Annotation): ${SemanticGroupAnnotation.annotationTimeSecs}%.2fs")
          println(f"• Phase 3 (Parquet Export): ${SemanticGroupAnnotation.writingTimeSecs}%.2fs")

          val total = SemanticGroupAnnotation.loadingTimeSecs + SemanticGroupAnnotation.annotationTimeSecs + SemanticGroupAnnotation.writingTimeSecs
          
          println(f"• TOTAL: ${total}%.2fs")
          println("=" * 70)

    } catch {
          case e: Exception => println(s"[FATAL ERROR] ${e.getMessage}")
            e.printStackTrace()

    } finally {
          driver.close()
          spark.stop()
          println("[MAIN] Done.")
    }
  }
}
