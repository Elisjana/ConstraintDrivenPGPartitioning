package annotationModule

import org.apache.spark.sql.{SparkSession, functions => F}
import java.io.{File, PrintWriter}
import scala.util.Try



object AnnotationStatsExporter {

    private val conf = SemanticGroupAnnotation.conf

    def main(args: Array[String]): Unit = {

          val nodesParquet = Try(conf.getString("paths.nodesCsvPath")).getOrElse("./output/neo4jExport/nodes_annotated") + ".parquet"
          val statsDir = Try(conf.getString("paths.output")).getOrElse("./output") + "/annotation-viz/stats"

          val spark = SparkSession.builder()
                .appName("AnnotationStatsExporter")
                .config("spark.driver.memory", "4g")
                .config("spark.sql.shuffle.partitions", "8")
                .getOrCreate()
          spark.sparkContext.setLogLevel("WARN")


          run(spark, nodesParquet, statsDir)
          if (!spark.conf.getOption("spark.app.name").contains("ConstraintDrivenPGPartitioningClusterMode"))
          spark.stop()

    }

    def run(spark: SparkSession, nodesParquetPath: String, outputDir: String): Unit = {

        import spark.implicits._

        val outDir = new File(outputDir)
        if (!outDir.exists()) outDir.mkdirs()


        println(s"\n[Stats] ══ Generating annotation stats from: $nodesParquetPath")
        val rawDf   = spark.read.parquet(nodesParquetPath)
        val hasMatchSource = rawDf.schema.fieldNames.contains("match_source")
        
        val df = rawDf.select( Seq($"node_ID", $"label", $"g_group") ++
            (if (hasMatchSource) Seq($"match_source") 
            else Seq.empty): _*
          )
          .withColumn("base_group", F.regexp_replace($"g_group", "_[0-9]+$", ""))
          .cache()

        val totalNodes = df.count()


        val finalRows: Array[(String, Long)] = df
              .groupBy("g_group").count()
              .orderBy(F.col("count").desc)
              .collect()
              .map(r => r.getString(0) -> r.getLong(1))

        val baseRows: Array[(String, Long)] = df
              .groupBy("base_group").count()
              .orderBy(F.col("count").desc)
              .collect()
              .map(r => r.getString(0) -> r.getLong(1))


        val nFinal   = finalRows.length
        val nBase    = baseRows.length
        val nShards  = nFinal - nBase      
        val sizes    = finalRows.map(_._2.toDouble)
        val avgSize  = totalNodes.toDouble / nFinal
        val variance = sizes.map(s => (s - avgSize) * (s - avgSize)).sum / sizes.length
        val stdSize  = math.sqrt(variance)

      
        val smallestBase = baseRows.last._1   

        writeCsv(outDir, "01_coverage.csv",header = "metric,value",rows   = Seq(
                s"total_nodes,$totalNodes",
                s"annotated_nodes,$totalNodes", "annotation_pct,100.00",
                s"n_final_groups,$nFinal",
                s"n_base_groups,$nBase",
                s"n_extra_shards,$nShards",
                s"max_group_size,${sizes.max.toLong}",
                s"min_group_size,${sizes.min.toLong}",
                f"avg_group_size,$avgSize%.0f",
                f"std_group_size,$stdSize%.0f",
                s"peripheral_group,$smallestBase"  
            )
        )

        println(f"[Stats] 01_coverage.csv  — $totalNodes nodes, $nFinal final groups ($nBase base + $nShards extra shards)")

        val labelRows = df.filter($"base_group" === smallestBase)
              .groupBy("label").count()
              .orderBy(F.col("count").desc)
              .collect()
              .map(r => r.getString(0) -> r.getLong(1))

        val smallTotal = labelRows.map(_._2).sum.toDouble


        writeCsv(outDir, "02_other_breakdown.csv",header = "label,node_count,pct_in_group,pct_in_total",rows   = labelRows.map { case (lbl, cnt) =>
              val pg  = if (smallTotal > 0) cnt / smallTotal * 100.0 else 0.0
              val tot = cnt.toDouble / totalNodes * 100.0
              f"$lbl,$cnt,$pg%.2f,$tot%.2f"
          }
        )
        println(f"[Stats] 02_other_breakdown.csv — ${labelRows.length} labels in merged-small bin '$smallestBase'")

      

        writeCsv(outDir, "03_group_distribution.csv", header = "base_group,total_nodes,n_shards,pct_of_total", rows   = baseRows.map { case (bg, cnt) =>
              val ns  = finalRows.count { case (fg, _) => fg == bg || fg.startsWith(bg + "_shard") }
              val pct = cnt.toDouble / totalNodes * 100.0
              f"$bg,$cnt,$ns,$pct%.2f"
          }
        )
        println(f"[Stats] 03_group_distribution.csv — $nBase base groups")

      

        val shardRe = "_([0-9]+)$".r
        writeCsv(outDir, "04_subgroup_distribution.csv", header = "group_key,base_group,shard_idx,node_count,pct_of_total", rows   = finalRows.map { case (fg, cnt) =>
            val (bg, si) = shardRe.findFirstMatchIn(fg) match {
                  case Some(m) => (fg.substring(0, fg.lastIndexOf("_")), m.group(1).toInt)
                  case None    => (fg, 0)
            }
            val pct = cnt.toDouble / totalNodes * 100.0
            f"$fg,$bg,$si,$cnt,$pct%.2f"
          }
        )
        println(f"[Stats] 04_subgroup_distribution.csv — $nFinal final groups (shards)")

      

        import spark.implicits._
        val unmatchedRows05: Array[(String, String, Long, String)] =
          if (hasMatchSource) { df.filter($"match_source" =!= "pattern")
              .groupBy("label", "match_source")
              .agg(F.count("*").as("cnt"), F.first("g_group").as("grp"))
              .orderBy(F.col("cnt").desc)
              .collect()
              .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3)))

          } else Array.empty


        writeCsv(outDir, "05_unmatched_labels.csv",header = "label,match_source,node_count,pct_of_total,assigned_group", rows   = unmatchedRows05.map { case (lbl, src, cnt, grp) =>
              val pct = cnt.toDouble / totalNodes * 100.0
              f"$lbl,$src,$cnt,$pct%.4f,$grp"
          }
        )

        val nUnmatchedNodes = unmatchedRows05.map(_._3).sum
        val nUnmatchedLabels = unmatchedRows05.map(_._1).distinct.length
        println(f"[Stats] 05_unmatched_labels.csv — $nUnmatchedLabels label(s) with non-pattern assignment, $nUnmatchedNodes node(s) total " + f"(source: ${if (hasMatchSource) "match_source column" else "N/A — rerun pipeline"})")
        println( "[Stats] ══ All 5 stat CSVs written ══")

        df.unpersist()
      }

  private def writeCsv(dir: File, name: String, header: String, rows: Seq[String]): Unit = {
        val pw = new PrintWriter(new File(dir, name), "UTF-8")
        try { pw.println(header); rows.foreach(pw.println) }
        
        finally pw.close()
  }
}
