package exportModule

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import com.typesafe.config.Config
import java.nio.file.Paths

class ConvertCsvToParquet(spark: SparkSession, conf: Config) {

  def run(): Unit = {
    val rootDir         = conf.getString("paths.rootDir")
    val outputDir       = s"$rootDir/output/neo4jExport"
    val nodesCsvPath     = s"$outputDir/nodes_annotated.csv"
    val relsCsvPath      = s"$outputDir/relations_annotated.csv"
    val nodesParquetPath = s"$outputDir/nodes_annotated.parquet"
    val relsParquetPath  = s"$outputDir/relations_annotated.parquet"

    // Normalization logic
    val labelAliases = Map("STUDIES_AT" -> "STUDY_AT", "WORKS_AT" -> "WORK_AT")
    val normLabel = udf { s: String =>
      if (s == null) null
      else {
        val t = s.trim.toUpperCase.replaceAll("\\s+", "_")
        labelAliases.getOrElse(t, t)
      }
    }

    // Process Nodes
    val nodesDf = readCsv(nodesCsvPath)
    val nodesDfNorm = if (nodesDf.columns.contains("label")) nodesDf.withColumn("label", normLabel(col("label"))) else nodesDf
    nodesDfNorm.write.mode("overwrite").parquet(nodesParquetPath)
    println(s"[PARQUET] Nodes written: $nodesParquetPath (Count: ${nodesDfNorm.count()})")

    // Process Relationships
    val relsDf = readCsv(relsCsvPath)
    val relsDfNorm = if (relsDf.columns.contains("label")) {
      relsDf.withColumn("label", normLabel(col("label")))
    } else if (relsDf.columns.contains("rel_Type")) {
      relsDf.withColumn("rel_Type", normLabel(col("rel_Type")))
    } else relsDf

    relsDfNorm.write.mode("overwrite").parquet(relsParquetPath)
    println(s"[PARQUET] Relationships written: $relsParquetPath (Count: ${relsDfNorm.count()})")
  }

  private def readCsv(path: String): DataFrame = {
    spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .option("quote", "\"")
      .option("escape", "\"")
      .csv(path)
  }
}
