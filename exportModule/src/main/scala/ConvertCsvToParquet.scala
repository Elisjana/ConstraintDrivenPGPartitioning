package exportModule

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions._
import com.typesafe.config.Config

class ConvertCsvToParquet(spark: SparkSession, conf: Config) {

  def run(): Unit = {
    val nodesCsvPath     = conf.getString("paths.nodesCsvPath")
    val relsCsvPath      = conf.getString("paths.relsCsvPath")
    val nodesParquetPath = conf.getString("paths.nodesParquetPath")
    val relsParquetPath  = conf.getString("paths.relsParquetPath")

    println(s"[INFO] Starting CSV to Parquet conversion...")

    // 1. Process Nodes
    val nodesDf = readCsv(nodesCsvPath)
    val nodesDfNorm = if (nodesDf.columns.contains("label")) {
      // Use the UDF from the companion object below
      nodesDf.withColumn("label", ConvertCsvToParquet.normLabel(col("label"))) 
    } else nodesDf
    
    val nodesCount = nodesDfNorm.count()
    nodesDfNorm.write.mode("overwrite").parquet(nodesParquetPath)
    println(s"[OK] Nodes written to: $nodesParquetPath (Count: ${nodesDfNorm.count()})")

    // 2. Process Relationships
    val relsDf = readCsv(relsCsvPath)
    val relLabelCol = if (relsDf.columns.contains("label")) "label" 
                      else if (relsDf.columns.contains("rel_Type")) "rel_Type" 
                      else ""

    val relsDfNorm = if (relLabelCol.nonEmpty) {
      relsDf.withColumn(relLabelCol, ConvertCsvToParquet.normLabel(col(relLabelCol)))
    } else relsDf


    val relsCount = relsDfNorm.count()
    relsDfNorm.write.mode("overwrite").parquet(relsParquetPath)
    println(s"[OK] Relationships written to: $relsParquetPath (Count: ${relsDfNorm.count()})")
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

object ConvertCsvToParquet {
  private val labelAliases = Map("STUDIES_AT" -> "STUDY_AT", "WORKS_AT" -> "WORK_AT")
  
  val normLabel: UserDefinedFunction = udf { (s: String) =>
    Option(s).map { str =>
      val t = str.trim.toUpperCase.replaceAll("\\s+", "_")
      labelAliases.getOrElse(t, t)
    }.orNull
  }
}