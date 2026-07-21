package convertModule

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions._
import com.typesafe.config.{Config, ConfigFactory}
import java.io.File

class ConvertCsvToParquet(spark: SparkSession, conf: Config) {

  def run(): Unit = {
    val nodesCsvPath         = conf.getString("paths.nodesCsvPath")
    val relsCsvPath          = conf.getString("paths.relsCsvPath")
    val groupRelsCsvPath     = conf.getString("paths.groupRelsCsvPath")
    val nodesParquetPath     = conf.getString("paths.nodesParquetPath")
    val relsParquetPath      = conf.getString("paths.relsParquetPath")
    val groupRelsParquetPath = conf.getString("paths.groupRelsParquetPath")

    val totalStart = System.currentTimeMillis()

    println("=" * 70)
    println("[PARQUET EXPORT] Starting CSV -> Parquet conversion for all 3 files")
    println("=" * 70)
    println(s"[PARQUET EXPORT] Input paths:")
    println(s"  nodes CSV           : $nodesCsvPath")
    println(s"  relations CSV       : $relsCsvPath")
    println(s"  group relations CSV : $groupRelsCsvPath")
    println(s"[PARQUET EXPORT] Output paths:")
    println(s"  nodes parquet           : $nodesParquetPath")
    println(s"  relations parquet       : $relsParquetPath")
    println(s"  group relations parquet : $groupRelsParquetPath")
    println()




    // ── 1. Annotated Nodes ────────────────────────────────────────────────
    val tNodes = System.currentTimeMillis()
    println(s"[PARQUET 1/3] Reading nodes CSV...")
    val nodesDf = readCsv(nodesCsvPath)

    val nodesDfNorm = 
    if (nodesDf.columns.contains("labels"))
        nodesDf.withColumn("labels", ConvertCsvToParquet.normLabel(col("labels")))
    else 
        nodesDf

    val nodesCount = nodesDfNorm.count()
    nodesDfNorm.write.mode("overwrite").option("compression", "snappy").parquet(nodesParquetPath)
    
    println(f"[PARQUET 1/3] Done — $nodesCount rows written in ${(System.currentTimeMillis() - tNodes) / 1000.0}%.2fs")
    println(s"[PARQUET 1/3] Output: $nodesParquetPath")
    println()



    // ── 2. Annotated Relations ────────────────────────────────────────────
    val tRels = System.currentTimeMillis()
    println(s"[PARQUET 2/3] Reading relations CSV...")
    val relsDf = readCsv(relsCsvPath)

    val relLabelCol = 
    if (relsDf.columns.contains("label"))    
        "label"
   else if (relsDf.columns.contains("rel_Type")) 
        "rel_Type"
    else ""
    
    val relsDfNorm = 
    if (relLabelCol.nonEmpty)
        relsDf.withColumn(relLabelCol, ConvertCsvToParquet.normLabel(col(relLabelCol)))
    else 
        relsDf


    val relsCount = relsDfNorm.count()
    relsDfNorm.write.mode("overwrite").option("compression", "snappy").parquet(relsParquetPath)
    println(f"[PARQUET 2/3] Done — $relsCount rows written in ${(System.currentTimeMillis() - tRels) / 1000.0}%.2fs")
    println(s"[PARQUET 2/3] Output: $relsParquetPath")
    println()

    // ── 3. Annotated Group Relations (SPLIT + MERGE_BLOCKED) ─────────────
    val tGroupRels = System.currentTimeMillis()
    println(s"[PARQUET 3/3] Reading group relations CSV...")
    val groupRelsDf    = readCsv(groupRelsCsvPath)
    val groupRelsCount = groupRelsDf.count()
    
    groupRelsDf.write.mode("overwrite").option("compression", "snappy").parquet(groupRelsParquetPath)
    
    println(f"[PARQUET 3/3] Done — $groupRelsCount rows written in ${(System.currentTimeMillis() - tGroupRels) / 1000.0}%.2fs")
    println(s"[PARQUET 3/3] Output: $groupRelsParquetPath")
    println()



    val totalTime = (System.currentTimeMillis() - totalStart) / 1000.0
    println("=" * 70)
    println("[PARQUET EXPORT] ALL 3 FILES CONVERTED SUCCESSFULLY")
    println(f"  nodes           : $nodesCount rows")
    println(f"  relations       : $relsCount rows")
    println(f"  group relations : $groupRelsCount rows")
    println(f"  TOTAL TIME      : ${totalTime}%.2fs")
    println("=" * 70)
  }

  private def readCsv(path: String): DataFrame =
    spark.read
      .option("header",      "true")
      .option("inferSchema", "true")
      .option("quote",       "\"")
      .option("escape",      "\"")
      .csv(path)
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
