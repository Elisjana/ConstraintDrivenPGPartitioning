package shinerModule

import org.apache.spark.sql.SparkSession
import com.typesafe.config.{ConfigFactory, Config => TSConfig}
import org.apache.spark.sql.functions.{max, col}
import java.io.File
import java.util.concurrent.{Executors, ConcurrentLinkedQueue}
import scala.concurrent.{Future, Await, ExecutionContext}
import scala.concurrent.duration.Duration

object Main {

  private def ensureDir(path: String): Unit =
    ReasoningMetrics.ensureDir(path)

  private def fileExists(path: String): Boolean =
    new File(path).exists()

  private def listRunDirs(runsRoot: String): Seq[File] = {
    val root = new File(runsRoot)
    if (!root.exists() || !root.isDirectory) Seq.empty
    else {
      root.listFiles()
        .filter(f => f.isDirectory && f.getName.startsWith("run_"))
        .sortBy(_.getName)
        .reverse
        .toSeq
    }
  }

  /**
    * Resolve a shared experiment runId.
    *
    * whole_dataset:
    *   - reuse latest run having partition total but missing whole
    *   - otherwise create new run
    *
    * per_partition:
    *   - reuse latest run having whole but missing partition total
    *   - otherwise create new run
    *
    * This allows either order:
    *   1) whole -> partition
    *   2) partition -> whole
    */
  private def resolveExperimentRunId(executionMode: String, runsRoot: String): String = {
    val candidate = listRunDirs(runsRoot).find { runDir =>
      val wholeMetrics     = new File(runDir, "whole/metrics.json").exists()
      val partitionMetrics = new File(runDir, "partition/total/metrics.json").exists()

      executionMode match {
        case "whole_dataset" => partitionMetrics && !wholeMetrics
        case "per_partition" => wholeMetrics && !partitionMetrics
        case _               => false
      }
    }

    candidate match {
      case Some(dir) =>
        println(s"[INFO] Reusing existing experiment run: ${dir.getName}")
        dir.getName
      case None =>
        val newId = ReasoningMetrics.newRunId()
        println(s"[INFO] Creating new experiment run: $newId")
        newId
    }
  }

  /**
    * If both whole and partition-total metrics exist under the same run folder,
    * generate comparison.
    */
  private def tryWriteComparison(runRoot: String, experimentsRoot: String): Unit = {
    val wholeMetricsPath     = s"$runRoot/whole/metrics.json"
    val partitionMetricsPath = s"$runRoot/partition/total/metrics.json"
    val comparisonDir        = s"$runRoot/comparison"

    if (fileExists(wholeMetricsPath) && fileExists(partitionMetricsPath)) {
      val wholeMetrics = ReasoningMetrics.parseRunMetricsJson(wholeMetricsPath)
      val partMetrics  = ReasoningMetrics.parseRunMetricsJson(partitionMetricsPath)

      val cmp = ReasoningMetrics.buildComparisonMetrics(
        whole = wholeMetrics,
        partitionTotal = partMetrics
      )

      ensureDir(comparisonDir)
      ReasoningMetrics.writeComparisonJson(cmp, s"$comparisonDir/comparison.json")
      ReasoningMetrics.writeComparisonRowCsv(cmp, s"$comparisonDir/comparison_row.csv")
      ReasoningMetrics.appendComparisonCsv(cmp, s"$experimentsRoot/comparison_summary.csv")

      println(s"[INFO] Comparison written to: $comparisonDir")
    } else {
      println(s"[INFO] Comparison not generated yet.")
      println(s"[INFO] whole exists     = ${fileExists(wholeMetricsPath)}")
      println(s"[INFO] partition exists = ${fileExists(partitionMetricsPath)}")
    }
  }

  def main(args: Array[String]): Unit = {

    /*val conf: TSConfig = {
      val cwd = new File(System.getProperty("user.dir"))
      val pathRoot = new File(cwd, "conf/application.conf")
      val pathModule = new File(cwd, "../conf/application.conf")
      val configFile = if (pathRoot.exists()) pathRoot else pathModule

      println(s"[DEBUG] Using config file at: ${configFile.getAbsolutePath}")

      if (!configFile.exists()) {
        throw new RuntimeException(s"CRITICAL: application.conf not found at ${configFile.getAbsolutePath}")
      }
      ConfigFactory.parseFile(configFile).resolve()
    }*/

    val conf: TSConfig = {
        val config = ConfigFactory.load("application.conf").resolve()
        
        println("[DEBUG] Successfully loaded application.conf from JAR resources.")
        
        config // The return value
    }


    /*val spark = SparkSession.builder()
      .appName("shinerModule")
      //.master(master)
      .config("spark.sql.ui.retainedExecutions", "0")
      .config("spark.ui.enabled", "false")
      .getOrCreate()*/

      val spark = SparkSession.builder()
        .appName("shinerModule")
        .config("spark.sql.ui.retainedExecutions", "0")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.sources.useV1SourceList", "parquet,csv,json,orc,text")  // ← ADD THIS
        .getOrCreate()



    try {
      val executionMode = if (conf.hasPath("shiner.mode")) conf.getString("shiner.mode") else "per_partition"

      // FIX: use separate parquets per mode:
      //   per_partition  → final parquets  (intra-partition edges only, with partition column)
      //   whole_dataset  → whole parquets  (ALL edges unfiltered, no partition column)
      val (nodesInputPath, edgesInputPath) = executionMode match {
        case "whole_dataset" =>
          (conf.getString("shiner.nodesWholeParquet"), conf.getString("shiner.relsWholeParquet"))
        case _ =>
          (conf.getString("shiner.nodesFinalParquet"), conf.getString("shiner.relsFinalParquet"))
      }

      // Edge types stored in reversed direction in the parquet that must be flipped for sHINER
      val edgeTypesToReverse: Set[String] =
        if (conf.hasPath("shiner.edgeTypesToReverse"))
          conf.getStringList("shiner.edgeTypesToReverse").toArray.map(_.toString).toSet
        else Set("HAS_CREATOR")

      println(s"[INFO] Mode=$executionMode  nodes=$nodesInputPath")
      println(s"[INFO] Edge types to reverse: ${edgeTypesToReverse.mkString(", ")}")

      val baseOutDir = conf.getString("shiner.outDir")

      val experimentsRoot = s"$baseOutDir/experiments"
      val runsRoot        = s"$experimentsRoot/runs"
      ensureDir(experimentsRoot)
      ensureDir(runsRoot)

      val runId   = resolveExperimentRunId(executionMode, runsRoot)
      val runRoot = s"$runsRoot/$runId"
      ensureDir(runRoot)

      val nodePartCol  = conf.getString("shiner.nodePartCol")
      val srcPartCol   = conf.getString("shiner.srcPartCol")
      val dstPartCol   = conf.getString("shiner.dstPartCol")
      val nodeLabelCol = conf.getString("shiner.nodeLabelCol")
      val relTypeCol   = conf.getString("shiner.relTypeCol")

      val nodeLabels = ReasoningMetrics.distinctNodeLabels(spark, nodesInputPath, nodeLabelCol)
      val edgeLabels = ReasoningMetrics.distinctEdgeLabels(spark, edgesInputPath, relTypeCol)

      def getCfg(mode: String, partId: Int, actualRunOutDir: String) = ShinerRunner.Config(
        mode                = mode,
        partition           = partId,
        nodesFinalParquet   = nodesInputPath,
        relsFinalParquet    = edgesInputPath,
        outDir              = actualRunOutDir,
        shinerHome          = conf.getString("shiner.shinerHome"),
        shinerJarName       = conf.getString("shiner.shinerJarName"),
        constraintsJsonl    = conf.getString("shiner.constraintsJsonl"),
        nodeIdCol           = conf.getString("shiner.nodeIdCol"),
        nodePartCol         = conf.getString("shiner.nodePartCol"),
        nodeLabelCol        = Some(nodeLabelCol),
        nodePropsCol        = Some(conf.getString("shiner.nodePropsCol")),
        srcIdCol            = conf.getString("shiner.srcIdCol"),
        dstIdCol            = conf.getString("shiner.dstIdCol"),
        relTypeCol          = Some(relTypeCol),
        relPropsCol         = Some(conf.getString("shiner.relPropsCol")),
        edgeTypesToReverse  = edgeTypesToReverse,
        ggdBatchSize        = if (conf.hasPath("shiner.ggdBatchSize")) conf.getInt("shiner.ggdBatchSize") else 50
      )

      executionMode match {

        case "whole_dataset" =>
          val wholeDir = s"$runRoot/whole"
          ensureDir(wholeDir)

          // SHINER writes to the normal output area, not inside experiments
          val actualRunOutDir = baseOutDir
          val shinerOutputDir = s"$baseOutDir/whole_graph/shiner_output"

          val before = ReasoningMetrics.countWholeInputGraph(
            spark = spark,
            nodesPath = nodesInputPath,
            edgesPath = edgesInputPath
          )

          val startNs = System.nanoTime()

          val cfg = getCfg("whole_dataset", 0, actualRunOutDir)
          val shinerExit = ShinerRunner.run(spark, cfg)

          val endNs = System.nanoTime()
          val runtimeSeconds = (endNs - startNs).toDouble / 1e9

          val afterResult = ReasoningMetrics.resolveAfterCountsFromShinerOutput(
            spark = spark,
            shinerOutputDir = shinerOutputDir,
            nodeLabels = nodeLabels,
            edgeLabels = edgeLabels,
            partitionId = None
          )

          val metrics = ReasoningMetrics.computeRunMetrics(
            mode = "whole_dataset",
            runtimeSeconds = runtimeSeconds,
            before = before,
            after = afterResult.after,
            exitCode = shinerExit,
            closureComputed = afterResult.closureComputed,
            closureSource = afterResult.closureSource
          )

          ReasoningMetrics.writeMetricsJson(metrics, s"$wholeDir/metrics.json")
          ReasoningMetrics.writeMetricsRowCsv(metrics, s"$wholeDir/metrics_row.csv")
          ReasoningMetrics.writeRunInfoJson(
            outputFile = s"$wholeDir/run_info.json",
            mode = "whole_dataset",
            partitionId = None,
            runId = runId,
            experimentDir = wholeDir,
            nodesInputPath = nodesInputPath,
            edgesInputPath = edgesInputPath,
            shinerOutputDir = shinerOutputDir
          )

          ReasoningMetrics.appendMetricsCsv(metrics, s"$experimentsRoot/metrics_summary.csv")

          tryWriteComparison(runRoot, experimentsRoot)

        case "per_partition" =>
          val maxPartRow = spark.read.format("parquet").load(nodesInputPath)
            .select(max(col(nodePartCol)))
            .collect()

          val maxPartition =
            if (maxPartRow.head.get(0) != null) maxPartRow.head.getInt(0) else 0

          val parallelism = if (conf.hasPath("shiner.parallelism")) conf.getInt("shiner.parallelism") else 2
          println(s"[INFO] Running ${ maxPartition + 1 } partitions with parallelism=$parallelism")

          val partitionRoot = s"$runRoot/partition"
          val totalRoot     = s"$partitionRoot/total"
          ensureDir(partitionRoot)
          ensureDir(totalRoot)

          // FIX: parallel partition processing — run `parallelism` partitions concurrently
          val executor = Executors.newFixedThreadPool(parallelism)
          implicit val ec = ExecutionContext.fromExecutor(executor)

          // Thread-safe results collection
          case class PartResult(
            p: Int,
            runtimeSeconds: Double,
            before: ReasoningMetrics.GraphCounts,
            afterResult: ReasoningMetrics.AfterCountsResult,
            shinerExit: Int
          )
          val resultQueue = new ConcurrentLinkedQueue[PartResult]()

          val futures = (0 to maxPartition).map { p =>
            Future {
              val actualRunOutDir = baseOutDir
              val shinerOutputDir = s"$baseOutDir/part=$p/shiner_output"

              val before = ReasoningMetrics.countPartitionInputGraph(
                spark = spark,
                nodesPath = nodesInputPath,
                edgesPath = edgesInputPath,
                nodePartitionCol = nodePartCol,
                srcPartitionCol = srcPartCol,
                dstPartitionCol = dstPartCol,
                partitionId = p
              )

              val startNs    = System.nanoTime()
              val cfg        = getCfg("per_partition", p, actualRunOutDir)
              val shinerExit = ShinerRunner.run(spark, cfg)
              val endNs      = System.nanoTime()
              val runtimeSeconds = (endNs - startNs).toDouble / 1e9

              val afterResult = ReasoningMetrics.resolveAfterCountsFromShinerOutput(
                spark = spark,
                shinerOutputDir = shinerOutputDir,
                nodeLabels = nodeLabels,
                edgeLabels = edgeLabels,
                partitionId = Some(p)
              )

              resultQueue.add(PartResult(p, runtimeSeconds, before, afterResult, shinerExit))
            }
          }

          // Wait for all partitions to complete
          Await.result(Future.sequence(futures), Duration.Inf)
          executor.shutdown()

          // Aggregate results in partition order
          import scala.collection.JavaConverters._
          val results = resultQueue.asScala.toSeq.sortBy(_.p)

          var totalRuntimeSeconds = 0.0
          var totalBeforeNodes    = 0L
          var totalBeforeEdges    = 0L
          var totalAfterNodes     = 0L
          var totalAfterEdges     = 0L
          var allClosureComputed  = true
          // FIX: aggregate exit codes — non-zero if any partition failed
          var aggregatedExitCode  = 0

          results.foreach { r =>
            val metrics = ReasoningMetrics.computeRunMetrics(
              mode = s"per_partition:${r.p}",
              runtimeSeconds = r.runtimeSeconds,
              before = r.before,
              after = r.afterResult.after,
              exitCode = r.shinerExit,
              closureComputed = r.afterResult.closureComputed,
              closureSource = r.afterResult.closureSource
            )

            ReasoningMetrics.appendMetricsCsv(metrics, s"$experimentsRoot/metrics_summary.csv")

            val partKDir = s"$partitionRoot/k_${r.p}"
            ensureDir(partKDir)
            ReasoningMetrics.writeMetricsJson(metrics, s"$partKDir/metrics.json")
            ReasoningMetrics.writeMetricsRowCsv(metrics, s"$partKDir/metrics_row.csv")

            totalRuntimeSeconds += r.runtimeSeconds
            totalBeforeNodes    += r.before.nodeCount
            totalBeforeEdges    += r.before.edgeCount
            totalAfterNodes     += (if (r.afterResult.closureComputed) r.afterResult.after.nodeCount else r.before.nodeCount)
            totalAfterEdges     += (if (r.afterResult.closureComputed) r.afterResult.after.edgeCount else r.before.edgeCount)
            allClosureComputed  = allClosureComputed && r.afterResult.closureComputed
            if (r.shinerExit != 0) aggregatedExitCode = r.shinerExit
          }

          val totalMetrics = ReasoningMetrics.computeRunMetrics(
            mode = "per_partition_total",
            runtimeSeconds = totalRuntimeSeconds,
            before = ReasoningMetrics.GraphCounts(totalBeforeNodes, totalBeforeEdges),
            after = ReasoningMetrics.GraphCounts(totalAfterNodes, totalAfterEdges),
            exitCode = aggregatedExitCode,
            closureComputed = allClosureComputed,
            closureSource = if (allClosureComputed) "aggregated_partition_runs" else "not_fully_available"
          )

          ReasoningMetrics.writeMetricsJson(totalMetrics, s"$totalRoot/metrics.json")
          ReasoningMetrics.writeMetricsRowCsv(totalMetrics, s"$totalRoot/metrics_row.csv")
          ReasoningMetrics.writeRunInfoJson(
            outputFile = s"$totalRoot/run_info.json",
            mode = "per_partition_total",
            partitionId = None,
            runId = runId,
            experimentDir = totalRoot,
            nodesInputPath = nodesInputPath,
            edgesInputPath = edgesInputPath,
            shinerOutputDir = s"$baseOutDir/part=*"
          )

          ReasoningMetrics.appendMetricsCsv(totalMetrics, s"$experimentsRoot/metrics_summary.csv")

          tryWriteComparison(runRoot, experimentsRoot)

        case other =>
          throw new RuntimeException(s"Unknown mode: $other")
      }

    } finally {
      spark.stop()
    }
  }
}