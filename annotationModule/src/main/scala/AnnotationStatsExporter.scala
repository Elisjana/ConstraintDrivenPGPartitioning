package annotationModule

// ══════════════════════════════════════════════════════════════════════════
//  AnnotationStatsExporter
//  ─────────────────────────────────────────────────────────────────────────
//  Reads the annotated-nodes Parquet written by Phase 3 and produces 4 CSV
//  files consumed by plot_annotation.py:
//
//    01_coverage.csv          — top-level metrics (totals, group counts, …)
//    02_other_breakdown.csv   — label composition of the merged-small bin
//    03_group_distribution.csv — base group sizes (pre-shard totals)
//    04_subgroup_distribution.csv — final shard sizes
//
//  Called automatically from Main after exportData(), OR standalone:
//    sbt "annotationModule/runMain annotationModule.AnnotationStatsExporter"
// ══════════════════════════════════════════════════════════════════════════

import org.apache.spark.sql.{SparkSession, functions => F}
import java.io.{File, PrintWriter}
import scala.util.Try

object AnnotationStatsExporter {

  private val conf = SemanticGroupAnnotation.conf

  // ── Standalone entry-point ────────────────────────────────────────────────
  def main(args: Array[String]): Unit = {
    val nodesParquet = Try(conf.getString("paths.nodesCsvPath"))
      .getOrElse("./output/neo4jExport/nodes_annotated") + ".parquet"
    val statsDir = Try(conf.getString("paths.output"))
      .getOrElse("./output") + "/annotation-viz/stats"

    // Build a local Spark session (or reuse one if Main already started it)
    val spark = SparkSession.builder()
      .appName("AnnotationStatsExporter")
      .config("spark.driver.memory", "4g")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    run(spark, nodesParquet, statsDir)
    // Only stop if we created the session ourselves (not if Main owns it)
    if (!spark.conf.getOption("spark.app.name").contains("ConstraintDrivenPGPartitioningClusterMode"))
      spark.stop()
  }

  // ── Called from Main (with existing SparkSession) ────────────────────────
  def run(spark: SparkSession, nodesParquetPath: String, outputDir: String): Unit = {
    import spark.implicits._

    val outDir = new File(outputDir)
    if (!outDir.exists()) outDir.mkdirs()

    println(s"\n[Stats] ══ Generating annotation stats from: $nodesParquetPath")

    // ── Load the annotated nodes parquet ────────────────────────────────────
    // Include match_source if present (written by SemanticGroupAnnotation STEP 7).
    // Falls back gracefully if the parquet was produced by an older pipeline run.
    val rawDf   = spark.read.parquet(nodesParquetPath)
    val hasMatchSource = rawDf.schema.fieldNames.contains("match_source")
    val df = rawDf
      .select(
        Seq($"node_ID", $"label", $"g_group") ++
        (if (hasMatchSource) Seq($"match_source") else Seq.empty): _*
      )
      // Derive base group by stripping numeric suffix _0, _1, _2, …
      .withColumn("base_group",
        F.regexp_replace($"g_group", "_[0-9]+$", ""))
      .cache()

    val totalNodes = df.count()

    // ── Per-final-group counts (with shards) ─────────────────────────────────
    val finalRows: Array[(String, Long)] = df
      .groupBy("g_group").count()
      .orderBy(F.col("count").desc)
      .collect()
      .map(r => r.getString(0) -> r.getLong(1))

    // ── Per-base-group counts (pre-shard totals) ──────────────────────────────
    val baseRows: Array[(String, Long)] = df
      .groupBy("base_group").count()
      .orderBy(F.col("count").desc)
      .collect()
      .map(r => r.getString(0) -> r.getLong(1))

    val nFinal   = finalRows.length
    val nBase    = baseRows.length
    val nShards  = nFinal - nBase      // extra shards beyond the base variants
    val sizes    = finalRows.map(_._2.toDouble)
    val avgSize  = totalNodes.toDouble / nFinal
    val variance = sizes.map(s => (s - avgSize) * (s - avgSize)).sum / sizes.length
    val stdSize  = math.sqrt(variance)

    // ────────────────────────────────────────────────────────────────────────
    // 01_coverage.csv — top-level annotation metrics
    // ────────────────────────────────────────────────────────────────────────
    // smallest base group key — used by the plot to label the peripheral group
    val smallestBase = baseRows.last._1   // lowest total_nodes

    writeCsv(outDir, "01_coverage.csv",
      header = "metric,value",
      rows   = Seq(
        s"total_nodes,$totalNodes",
        s"annotated_nodes,$totalNodes",
        "annotation_pct,100.00",
        s"n_final_groups,$nFinal",
        s"n_base_groups,$nBase",
        s"n_extra_shards,$nShards",
        s"max_group_size,${sizes.max.toLong}",
        s"min_group_size,${sizes.min.toLong}",
        f"avg_group_size,$avgSize%.0f",
        f"std_group_size,$stdSize%.0f",
        s"peripheral_group,$smallestBase"  // smallest group — all nodes ARE matched
      )
    )
    println(f"[Stats] 01_coverage.csv  — $totalNodes nodes, $nFinal final groups ($nBase base + $nShards extra shards)")

    // ────────────────────────────────────────────────────────────────────────
    // 02_other_breakdown.csv — label composition of the peripheral (smallest) group
    //
    // The peripheral group is the base group with the fewest total nodes.
    // All nodes in this group ARE matched by GGD constraints — they matched
    // smaller / more specific patterns (e.g. Person-centric, Forum-centric GGDs)
    // that form a cluster separate from the large Post/Comment groups because
    // merging them would exceed GROUP_CAP.
    // Showing their label breakdown reveals the "peripheral" node types in the
    // constraint graph — types that participate in smaller pattern clusters.
    // ────────────────────────────────────────────────────────────────────────
    val labelRows = df.filter($"base_group" === smallestBase)
      .groupBy("label").count()
      .orderBy(F.col("count").desc)
      .collect()
      .map(r => r.getString(0) -> r.getLong(1))

    val smallTotal = labelRows.map(_._2).sum.toDouble
    writeCsv(outDir, "02_other_breakdown.csv",
      header = "label,node_count,pct_in_group,pct_in_total",
      rows   = labelRows.map { case (lbl, cnt) =>
        val pg  = if (smallTotal > 0) cnt / smallTotal * 100.0 else 0.0
        val tot = cnt.toDouble / totalNodes * 100.0
        f"$lbl,$cnt,$pg%.2f,$tot%.2f"
      }
    )
    println(f"[Stats] 02_other_breakdown.csv — ${labelRows.length} labels in merged-small bin '$smallestBase'")

    // ────────────────────────────────────────────────────────────────────────
    // 03_group_distribution.csv — base groups (pre-shard totals)
    // ────────────────────────────────────────────────────────────────────────
    writeCsv(outDir, "03_group_distribution.csv",
      header = "base_group,total_nodes,n_shards,pct_of_total",
      rows   = baseRows.map { case (bg, cnt) =>
        // Count how many final-group rows belong to this base (shard 0 + all _shardN)
        val ns  = finalRows.count { case (fg, _) => fg == bg || fg.startsWith(bg + "_shard") }
        val pct = cnt.toDouble / totalNodes * 100.0
        f"$bg,$cnt,$ns,$pct%.2f"
      }
    )
    println(f"[Stats] 03_group_distribution.csv — $nBase base groups")

    // ────────────────────────────────────────────────────────────────────────
    // 04_subgroup_distribution.csv — final shard groups
    // ────────────────────────────────────────────────────────────────────────
    val shardRe = "_([0-9]+)$".r
    writeCsv(outDir, "04_subgroup_distribution.csv",
      header = "group_key,base_group,shard_idx,node_count,pct_of_total",
      rows   = finalRows.map { case (fg, cnt) =>
        val (bg, si) = shardRe.findFirstMatchIn(fg) match {
          case Some(m) => (fg.substring(0, fg.lastIndexOf("_")), m.group(1).toInt)
          case None    => (fg, 0)
        }
        val pct = cnt.toDouble / totalNodes * 100.0
        f"$fg,$bg,$si,$cnt,$pct%.2f"
      }
    )
    println(f"[Stats] 04_subgroup_distribution.csv — $nFinal final groups (shards)")

    // ────────────────────────────────────────────────────────────────────────
    // 05_unmatched_labels.csv — nodes NOT directly matched by any GGD constraint.
    //
    // Source: the match_source column written by SemanticGroupAnnotation STEP 7.
    //   "pattern"            → LHS matched a GGD constraint directly (GGD-matched)
    //   "neighbour_fallback" → no GGD match; group assigned via most-connected neighbour
    //   "label_fallback"     → no GGD match AND no matched neighbour; label default
    //
    // This is annotation-time truth — no post-hoc constraint-file comparison needed.
    // Falls back to empty CSV (0 unmatched) if match_source column is absent.
    // ────────────────────────────────────────────────────────────────────────
    import spark.implicits._
    val unmatchedRows05: Array[(String, String, Long, String)] =
      if (hasMatchSource) {
        df.filter($"match_source" =!= "pattern")
          .groupBy("label", "match_source")
          .agg(F.count("*").as("cnt"), F.first("g_group").as("grp"))
          .orderBy(F.col("cnt").desc)
          .collect()
          .map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3)))
      } else Array.empty

    writeCsv(outDir, "05_unmatched_labels.csv",
      header = "label,match_source,node_count,pct_of_total,assigned_group",
      rows   = unmatchedRows05.map { case (lbl, src, cnt, grp) =>
        val pct = cnt.toDouble / totalNodes * 100.0
        f"$lbl,$src,$cnt,$pct%.4f,$grp"
      }
    )
    val nUnmatchedNodes = unmatchedRows05.map(_._3).sum
    val nUnmatchedLabels = unmatchedRows05.map(_._1).distinct.length
    println(f"[Stats] 05_unmatched_labels.csv — $nUnmatchedLabels label(s) with non-pattern assignment, $nUnmatchedNodes node(s) total " +
            f"(source: ${if (hasMatchSource) "match_source column" else "N/A — rerun pipeline"})")
    println( "[Stats] ══ All 5 stat CSVs written ══")

    df.unpersist()
  }

  // ── Utility: write a CSV file ────────────────────────────────────────────
  private def writeCsv(dir: File, name: String, header: String, rows: Seq[String]): Unit = {
    val pw = new PrintWriter(new File(dir, name), "UTF-8")
    try { pw.println(header); rows.foreach(pw.println) }
    finally pw.close()
  }
}
