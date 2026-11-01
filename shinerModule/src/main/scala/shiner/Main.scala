package shinerModule

import org.apache.spark.sql.SparkSession
import com.typesafe.config.{ConfigFactory, Config => TSConfig}
import org.apache.spark.sql.functions.{max, col}
import java.io.File
import scala.util.Try

object Main {

      private def ensureDir(path: String): Unit = ReasoningMetrics.ensureDir(path)
      private def fileExists(path: String): Boolean = new File(path).exists()

      private def listRunDirs(runsRoot: String): Seq[File] = {
            val root = new File(runsRoot)
            if (!root.isDirectory) 
                  Seq.empty
            else 
                  root.listFiles().filter(_.isDirectory).toSeq.sortBy(_.getName).reverse
      }

      private def resolveExperimentRunId(executionMode: String, runsRoot: String, activeDataset: String): String = {
            val candidate = listRunDirs(runsRoot).find { runDir =>
                  val wholeMetricsFile     = new File(runDir, "whole/metrics.json")
                  val partitionMetricsFile = new File(runDir, "partition/total/metrics.json")
                  val wholeMetrics     = wholeMetricsFile.exists()
                  val partitionMetrics = partitionMetricsFile.exists()

                  val existingMetricsFile =
                        if (wholeMetrics) 
                              Some(wholeMetricsFile)

                        else if (partitionMetrics) 
                              Some(partitionMetricsFile)

                        else 
                              None


                  val sameDataset = existingMetricsFile.forall { f =>
                        Try(ReasoningMetrics.parseRunMetricsJson(f.getAbsolutePath).dataset).getOrElse("") == activeDataset
                  }

                  sameDataset && (executionMode match {
                        case "whole_dataset" => partitionMetrics && !wholeMetrics
                        case "per_partition" => wholeMetrics && !partitionMetrics
                        case _               => false
                  })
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

            val jvmMainStartMs = System.currentTimeMillis()

            val conf: TSConfig = {
                  val config = ConfigFactory.load().resolve()
                  println(s"[DEBUG] Loaded config; activeDataset=${config.getString("activeDataset")}")

                  config
            }

            val schedulingDelaySeconds: Double =
                  if (conf.hasPath("shiner.submittedAtEpochMs"))
                        math.max(0.0, (jvmMainStartMs - conf.getLong("shiner.submittedAtEpochMs")).toDouble / 1000.0)
                  else -1.0

            val spark = {
                  val builder = SparkSession.builder()
                        .appName("shinerModule")
                        .config("spark.sql.ui.retainedExecutions", "0")
                        .config("spark.ui.enabled", "false")
                        .config("spark.sql.sources.useV1SourceList", "parquet,csv,json,orc,text")

                  if (conf.hasPath("shiner.forceLocalSparkMaster"))
                        builder.master(conf.getString("shiner.forceLocalSparkMaster"))

                  builder.getOrCreate()
            }


      try {
            val executionMode = if (conf.hasPath("shiner.mode")) conf.getString("shiner.mode") else "per_partition"
            val (nodesInputPath, edgesInputPath) = executionMode match {
                  case "whole_dataset" =>
                  (conf.getString("shiner.nodesWholeParquet"), conf.getString("shiner.relsWholeParquet"))
                  
                  case _ =>
                  (conf.getString("shiner.nodesFinalParquet"), conf.getString("shiner.relsFinalParquet"))
            }

            val edgeTypesToReverse: Set[String] =
                  if (conf.hasPath("shiner.edgeTypesToReverse"))
                        conf.getStringList("shiner.edgeTypesToReverse").toArray.map(_.toString).toSet

                  else Set("HAS_CREATOR")

            val activeDataset = if (conf.hasPath("activeDataset")) conf.getString("activeDataset") else "LDBC"
            val constraintsJsonl = conf.getString("shiner.constraintsJsonl")

            val kLabel = {
                  val kRegex = """_k(\d+)""".r
                  kRegex.findFirstMatchIn(nodesInputPath).map(m => s"k${m.group(1)}").getOrElse("whole")
            }

            println(s"[INFO] Dataset:     $activeDataset")
            println(s"[INFO] kLabel:      $kLabel")
            println(s"[INFO] Constraints: $constraintsJsonl")
            println(s"[INFO] Mode=$executionMode  nodes=$nodesInputPath")
            println(s"[INFO] Edge types to reverse: ${edgeTypesToReverse.mkString(", ")}")

            val baseOutDir = conf.getString("shiner.outDir")

            val experimentsRoot = 
            if (conf.hasPath("shiner.experimentsRoot")) 
                  conf.getString("shiner.experimentsRoot")
            else 
                  s"$baseOutDir/experiments"



            val runsRoot = s"$experimentsRoot/runs"
            ensureDir(experimentsRoot)
            ensureDir(runsRoot)

            val runId   = if (conf.hasPath("shiner.runId")) conf.getString("shiner.runId")
                        else resolveExperimentRunId(executionMode, runsRoot, activeDataset)
            val runRoot = s"$runsRoot/$runId"
            ensureDir(runRoot)


            val nodePartCol  = conf.getString("shiner.nodePartCol")
            val srcPartCol   = conf.getString("shiner.srcPartCol")
            val dstPartCol   = conf.getString("shiner.dstPartCol")
            val nodeLabelCol = conf.getString("shiner.nodeLabelCol")
            val relTypeCol   = conf.getString("shiner.relTypeCol")

            val (constraintNodeLabels, constraintEdgeLabels, _) =
                  ShinerRunner.extractLabelsAndRestrictionsFromConstraints(constraintsJsonl)
            val nodeLabels = ReasoningMetrics.distinctNodeLabels(spark, nodesInputPath, nodeLabelCol) ++ constraintNodeLabels
            val edgeLabels = ReasoningMetrics.distinctEdgeLabels(spark, edgesInputPath, relTypeCol) ++ constraintEdgeLabels




      def getCfg(mode: String, partId: Int, actualRunOutDir: String, heapGb: Int, coresPerPartition: Int = 0) = ShinerRunner.Config(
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
            ggdBatchSize        = if (conf.hasPath("shiner.ggdBatchSize")) conf.getInt("shiner.ggdBatchSize") else 50,
            maxTimeoutMs        = if (conf.hasPath("shiner.maxTimeoutMs")) conf.getLong("shiner.maxTimeoutMs") else 86400000L,
            subgraphThreshold   = if (conf.hasPath("shiner.subgraphThreshold")) conf.getLong("shiner.subgraphThreshold") else 1000000L,
            subprocessHeapGb    = heapGb,
            coresPerPartition   = coresPerPartition,
            maxClosureRounds    = if (conf.hasPath("shiner.maxClosureRounds")) conf.getInt("shiner.maxClosureRounds") else 10
      )

      executionMode match {

            case "whole_dataset" =>
            val wholeDir = s"$runRoot/whole"
            ensureDir(wholeDir)

            val actualRunOutDir = s"$baseOutDir/work/$runId"
            val shinerOutputDir = s"$actualRunOutDir/whole_graph/shiner_output"

            val before = ReasoningMetrics.countWholeInputGraph(
                  spark = spark,
                  nodesPath = nodesInputPath,
                  edgesPath = edgesInputPath
            )

            val wholeHeapGb = if (conf.hasPath("shiner.totalRamBudgetGb")) conf.getInt("shiner.totalRamBudgetGb") else 175
            val startNs = System.nanoTime()
            val cfg    = getCfg("whole_dataset", 0, actualRunOutDir, heapGb = wholeHeapGb)
            val result = ShinerRunner.run(spark, cfg)
            val endNs = System.nanoTime()
            val rawRuntimeSeconds = (endNs - startNs).toDouble / 1e9
            val reasoningOnlySeconds = result.pureReasoningSeconds

            val afterResult = ReasoningMetrics.resolveAfterCountsFromShinerOutput(
                  spark = spark,
                  shinerOutputDir = shinerOutputDir,
                  nodeLabels = nodeLabels,
                  edgeLabels = edgeLabels,
                  partitionId = None
            )

            val typeValidNewEdges = Try(ReasoningMetrics.computeTypeValidNewEdges(
                  spark = spark,
                  constraintsJsonl = constraintsJsonl,
                  nodesInputPath = nodesInputPath,
                  nodeIdCol = conf.getString("shiner.nodeIdCol"),
                  nodeLabelCol = nodeLabelCol,
                  sources = Seq(ReasoningMetrics.NewEdgeSource(edgesInputPath, None, shinerOutputDir))
            )).getOrElse(-1L)

            val metrics = ReasoningMetrics.computeRunMetrics(
                  mode = "whole_dataset",
                  dataset = activeDataset,
                  kLabel = "whole",
                  runtimeSeconds = reasoningOnlySeconds,
                  rawRuntimeSeconds = rawRuntimeSeconds,
                  engineStartupOverheadSeconds = result.startupOverheadSeconds,
                  schedulingDelaySeconds = schedulingDelaySeconds,
                  before = before,
                  after = afterResult.after,
                  exitCode = result.exitCode,
                  closureComputed = afterResult.closureComputed,
                  closureSource = afterResult.closureSource,
                  hopBreakdown = result.hopSummaries,
                  typeValidNewEdges = typeValidNewEdges,
                  closureRoundsRun = result.closureRoundsRun,
                  closureConverged = result.closureConverged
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

            val maxPartition = if (maxPartRow.head.get(0) != null) maxPartRow.head.getInt(0) else 0
            val numPartitions = maxPartition + 1
            val totalRamBudgetGb = if (conf.hasPath("shiner.totalRamBudgetGb")) conf.getInt("shiner.totalRamBudgetGb") else 180
            val minHeapPerPartitionGb = if (conf.hasPath("shiner.minHeapPerPartitionGb")) conf.getInt("shiner.minHeapPerPartitionGb") else 16
            val perPartitionHeapGb = math.max(minHeapPerPartitionGb, totalRamBudgetGb)
            val totalCores = Runtime.getRuntime.availableProcessors()
            val coresPerPartition = totalCores

            println(s"[INFO] Running $numPartitions partitions sequentially " +
                  s"(K=$numPartitions), perPartitionHeapGb=$perPartitionHeapGb (totalRamBudgetGb=$totalRamBudgetGb), " +
                  s"coresPerPartition=$coresPerPartition (totalCores=$totalCores)")

            val partitionRoot = s"$runRoot/partition"
            val totalRoot     = s"$partitionRoot/total"
            ensureDir(partitionRoot)
            ensureDir(totalRoot)



            val wallClockStartNs = System.nanoTime()

            case class PartResult(
                  p: Int,
                  runtimeSeconds: Double,
                  rawRuntimeSeconds: Double,
                  startupOverheadSeconds: Double,
                  before: ReasoningMetrics.GraphCounts,
                  afterResult: ReasoningMetrics.AfterCountsResult,
                  shinerExit: Int,
                  hopSummaries: Seq[ReasoningMetrics.HopSummary],
                  firstReasoningStartNs: Long,
                  lastReasoningEndNs: Long,
                  closureRoundsRun: Int,
                  closureConverged: Boolean
            )

            val distributedOnlyPartition: Option[Int] =
                  if (conf.hasPath("shiner.distributedOnlyPartition")) Some(conf.getInt("shiner.distributedOnlyPartition")) else None
            val partitionsToRun: Seq[Int] = distributedOnlyPartition match {
                  case Some(p) => Seq(p)
                  case None    => (0 to maxPartition)
            }

            val results = partitionsToRun.map { p =>
                  val actualRunOutDir = s"$baseOutDir/work/$runId"
                  val shinerOutputDir = s"$actualRunOutDir/part=$p/shiner_output"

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
                  val cfg        = getCfg("per_partition", p, actualRunOutDir, heapGb = perPartitionHeapGb, coresPerPartition = coresPerPartition)
                  val result     = ShinerRunner.run(spark, cfg)
                  val endNs      = System.nanoTime()
                  val rawRuntimeSeconds = (endNs - startNs).toDouble / 1e9
                  val reasoningOnlySeconds = result.pureReasoningSeconds

                  val afterResult = ReasoningMetrics.resolveAfterCountsFromShinerOutput(
                        spark = spark,
                        shinerOutputDir = shinerOutputDir,
                        nodeLabels = nodeLabels,
                        edgeLabels = edgeLabels,
                        partitionId = Some(p)
                  )

                  PartResult(p, reasoningOnlySeconds, rawRuntimeSeconds, result.startupOverheadSeconds, before, afterResult, result.exitCode, result.hopSummaries, result.firstReasoningStartNs, result.lastReasoningEndNs, result.closureRoundsRun, result.closureConverged)
            }

            val wallClockEndNs = System.nanoTime()
            val wallClockRuntimeSeconds = (wallClockEndNs - wallClockStartNs).toDouble / 1e9

            var sumRuntimeSeconds        = 0.0
            var totalRawRuntimeSeconds   = 0.0
            var totalStartupOverheadSecs = 0.0
            var totalBeforeNodes    = 0L
            var totalBeforeEdges    = 0L
            var totalAfterNodes     = 0L
            var totalAfterEdges     = 0L
            var allClosureComputed  = true
            var aggregatedExitCode  = 0
            var maxClosureRoundsRun = 0
            var allClosureConverged = true

            results.foreach { r =>
                  val metrics = ReasoningMetrics.computeRunMetrics(
                        mode = s"per_partition:${r.p}",
                        dataset = activeDataset,
                        kLabel = kLabel,
                        runtimeSeconds = r.runtimeSeconds,
                        rawRuntimeSeconds = r.rawRuntimeSeconds,
                        engineStartupOverheadSeconds = r.startupOverheadSeconds,
                        schedulingDelaySeconds = schedulingDelaySeconds,
                        before = r.before,
                        after = r.afterResult.after,
                        exitCode = r.shinerExit,
                        closureComputed = r.afterResult.closureComputed,
                        closureSource = r.afterResult.closureSource,
                        hopBreakdown = r.hopSummaries,
                        closureRoundsRun = r.closureRoundsRun,
                        closureConverged = r.closureConverged
                  )

            ReasoningMetrics.appendMetricsCsv(metrics, s"$experimentsRoot/metrics_summary.csv")

            val partKDir = s"$partitionRoot/k_${r.p}"
            ensureDir(partKDir)
            ReasoningMetrics.writeMetricsJson(metrics, s"$partKDir/metrics.json")
            ReasoningMetrics.writeMetricsRowCsv(metrics, s"$partKDir/metrics_row.csv")

            sumRuntimeSeconds        += r.runtimeSeconds
            totalRawRuntimeSeconds   += r.rawRuntimeSeconds
            totalStartupOverheadSecs += r.startupOverheadSeconds
            totalBeforeNodes    += r.before.nodeCount
            totalBeforeEdges    += r.before.edgeCount

            totalAfterNodes     += (
                if (r.afterResult.closureComputed) r.afterResult.after.nodeCount 
                else r.before.nodeCount)

            totalAfterEdges     += (
                if (r.afterResult.closureComputed) r.afterResult.after.edgeCount 
                else r.before.edgeCount)

            allClosureComputed = allClosureComputed && r.afterResult.closureComputed
            maxClosureRoundsRun = math.max(maxClosureRoundsRun, r.closureRoundsRun)
            allClosureConverged = allClosureConverged && r.closureConverged

            if (r.shinerExit != 0) aggregatedExitCode = r.shinerExit

          }




            if (distributedOnlyPartition.isEmpty) {
            val aggregatedHopSummaries: Seq[ReasoningMetrics.HopSummary] =
                  results.flatMap(_.hopSummaries)
                        .groupBy(_.hop)
                        .map { case (hop, summaries) => ReasoningMetrics.HopSummary(
                                    hop                 = hop,
                                    ggdCount            = summaries.headOption.map(_.ggdCount).getOrElse(0),
                                    completedCount      = summaries.map(_.completedCount).sum,
                                    timedOutCount       = summaries.map(_.timedOutCount).sum,
                                    totalRuntimeSeconds = summaries.map(_.totalRuntimeSeconds).sum,
                                    ggdIndices          = summaries.headOption.map(_.ggdIndices).getOrElse(Seq.empty)
                              )
                        }
                        .toSeq.sortBy(_.hop)

                  println(s"[INFO] Wall-clock total (raw, incl. warm-up): ${wallClockRuntimeSeconds.toInt}s | " +
                        s"Sum of partition pure-reasoning times (warm-up excluded): ${sumRuntimeSeconds.toInt}s")

                  val partitionSources = (0 to maxPartition).map { p =>
                        ReasoningMetrics.NewEdgeSource(
                              edgesInputPath  = edgesInputPath,
                              partitionFilter = Some((srcPartCol, dstPartCol, p)),
                              shinerOutputDir = s"$baseOutDir/work/$runId/part=$p/shiner_output"
                        )
                  }

                  val typeValidNewEdges = Try(ReasoningMetrics.computeTypeValidNewEdges(
                        spark = spark,
                        constraintsJsonl = constraintsJsonl,
                        nodesInputPath = nodesInputPath,
                        nodeIdCol = conf.getString("shiner.nodeIdCol"),
                        nodeLabelCol = nodeLabelCol,
                        sources = partitionSources
                  )).getOrElse(-1L)

                  val totalMetrics = ReasoningMetrics.computeRunMetrics(
                        mode = "per_partition_total",
                        dataset = activeDataset,
                        kLabel = kLabel,
                        runtimeSeconds = sumRuntimeSeconds,
                        rawRuntimeSeconds = wallClockRuntimeSeconds,
                        engineStartupOverheadSeconds = totalStartupOverheadSecs,
                        schedulingDelaySeconds = schedulingDelaySeconds,
                        before = ReasoningMetrics.GraphCounts(totalBeforeNodes, totalBeforeEdges),
                        after = ReasoningMetrics.GraphCounts(totalAfterNodes, totalAfterEdges),
                        exitCode = aggregatedExitCode,
                        closureComputed = allClosureComputed,
                        closureSource = if (allClosureComputed) "aggregated_partition_runs" else "not_fully_available",
                        hopBreakdown = aggregatedHopSummaries,
                        typeValidNewEdges = typeValidNewEdges,
                        closureRoundsRun = maxClosureRoundsRun,
                        closureConverged = allClosureConverged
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
                        shinerOutputDir = s"$baseOutDir/work/$runId/part=*"
                  )

                  ReasoningMetrics.appendMetricsCsv(totalMetrics, s"$experimentsRoot/metrics_summary.csv")

                  tryWriteComparison(runRoot, experimentsRoot)
            }

                  case other => throw new RuntimeException(s"Unknown mode: $other")
            }

      } finally {
            spark.stop()
      }
  }
}