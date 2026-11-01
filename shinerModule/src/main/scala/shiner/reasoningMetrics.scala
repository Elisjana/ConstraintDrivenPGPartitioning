package shinerModule

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.col
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardOpenOption}
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import scala.collection.JavaConverters._
import scala.util.Try



object ReasoningMetrics {

      case class GraphCounts(
            nodeCount: Long,
            edgeCount: Long
      )

      case class AfterCountsResult(
            after: GraphCounts,
            closureComputed: Boolean,
            closureSource: String
      )

      case class HopSummary(
            hop: Int,
            ggdCount: Int,
            completedCount: Int,
            timedOutCount: Int,
            totalRuntimeSeconds: Double,
            ggdIndices: Seq[Int] = Seq.empty
      )

      case class RunMetrics(
            mode: String,
            dataset: String = "",
            kLabel: String = "",
            runtimeSeconds: Double,
            rawRuntimeSeconds: Double = 0.0,
            engineStartupOverheadSeconds: Double = 0.0,
            schedulingDelaySeconds: Double = -1.0,
            inputNodes: Long,
            inputEdges: Long,
            outputNodes: Long,
            outputEdges: Long,
            newNodes: Long,
            newEdges: Long,
            nodeGrowthPercent: Double,
            edgeGrowthPercent: Double,
            reasoningExitCode: Int,
            closureComputed: Boolean,
            closureSource: String,
            violationCount: Long,
            timestamp: String,
            hopBreakdown: Seq[HopSummary] = Seq.empty,
            typeValidNewEdges: Long = -1L,
            closureRoundsRun: Int = 1,
            closureConverged: Boolean = true
      )

      case class ComparisonMetrics(
            wholeMode: String,
            partitionMode: String,
            wholeRuntimeSeconds: Double,
            partitionTotalRuntimeSeconds: Double,
            runtimeDifferenceSeconds: Double,
            runtimeRatio: Double,
            wholeNewNodes: Long,
            partitionTotalNewNodes: Long,
            nodeClosureLoss: Long,
            nodeClosureRetentionPercent: Double,
            wholeNewEdges: Long,
            partitionTotalNewEdges: Long,
            edgeClosureLoss: Long,
            edgeClosureRetentionPercent: Double,
            wholeClosureComputed: Boolean,
            partitionClosureComputed: Boolean,
            constraintPreservationRatio: Double,
            timestamp: String
      )

      private val TsFmt = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
      private val RunFmt = DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss")

      def newRunId(): String = "run_" + LocalDateTime.now().format(RunFmt)

      def ensureDir(path: String): Unit = {
            val p = Paths.get(path)

            if (!Files.exists(p)) 
            Files.createDirectories(p)
      }

      private def safeCount(df: DataFrame): Long = df.count()

      def countWholeInputGraph(
            spark: SparkSession,
            nodesPath: String,
            edgesPath: String
        
      ): GraphCounts = {
            val nodesDf = spark.read.format("parquet").load(nodesPath)
            val edgesDf = spark.read.format("parquet").load(edgesPath)

            GraphCounts(
                  nodeCount = safeCount(nodesDf),
                  edgeCount = safeCount(edgesDf)
            )
      }

      def countPartitionInputGraph(
            spark: SparkSession,
            nodesPath: String,
            edgesPath: String,
            nodePartitionCol: String,
            srcPartitionCol: String,
            dstPartitionCol: String,
            partitionId: Int

      ): GraphCounts = {
            val nodesDf = spark.read.format("parquet").load(nodesPath).filter(col(nodePartitionCol) === partitionId)
            val edgesDf = spark.read.format("parquet").load(edgesPath).filter(col(srcPartitionCol) === partitionId && col(dstPartitionCol) === partitionId)

            GraphCounts(
            nodeCount = safeCount(nodesDf),
            edgeCount = safeCount(edgesDf)
            )
      }

      def distinctNodeLabels(
            spark: SparkSession,
            nodesPath: String,
            nodeLabelCol: String

      ): Set[String] = {spark.read.format("parquet").load(nodesPath)
            .select(col(nodeLabelCol))
            .distinct()
            .collect()
            .flatMap(r => Option(r.get(0)).map(_.toString.trim))
            .filter(_.nonEmpty)
            .toSet
      }

      def distinctEdgeLabels(
            spark: SparkSession,
            edgesPath: String,
            relTypeCol: String

      ): Set[String] = {spark.read.format("parquet").load(edgesPath)
            .select(col(relTypeCol))
            .distinct()
            .collect()
            .flatMap(r => Option(r.get(0)).map(_.toString.trim))
            .filter(_.nonEmpty)
            .toSet
      }

      case class RhsEdgeSchema(edgeLabel: String, expectedSrcLabel: String, expectedDstLabel: String)

      private val ridPat = """"id"\s*:\s*"([^"]+)"""".r
      private val rObjPat = """\{[^{}]*\}""".r
      private val rVarPat = """"var"\s*:\s*"([^"]+)"""".r
      private val rLblPat = """"label"\s*:\s*"([^"]+)"""".r
      private val rSrcPat = """"src"\s*:\s*"([^"]+)"""".r
      private val rDstPat = """"dst"\s*:\s*"([^"]+)"""".r

      def parseRhsEdgeSchemas(constraintsJsonl: String): Seq[RhsEdgeSchema] = {
      val source = scala.io.Source.fromFile(constraintsJsonl)
      try {
            source.getLines().filter(_.trim.nonEmpty).flatMap { line =>
            val rhsIdx = line.indexOf("\"rhs\"")

            if (rhsIdx < 0) 
                  Seq.empty

            else {
                  val rhsSegment = line.substring(rhsIdx)
                  val objs = rObjPat.findAllIn(rhsSegment).toList

                  val varLabel: Map[String, String] = objs
                        .filter(o => !o.contains("\"src\"") && !o.contains("\"dst\""))
                        .flatMap { o =>
                              for {
                                    v <- rVarPat.findFirstMatchIn(o).map(_.group(1))
                                    l <- rLblPat.findFirstMatchIn(o).map(_.group(1))
                              } yield v -> l
                        }.toMap

                  objs.filter(o => o.contains("\"src\"") && o.contains("\"dst\""))
                        .flatMap { o =>
                              for {
                                    l <- rLblPat.findFirstMatchIn(o).map(_.group(1))
                                    s <- rSrcPat.findFirstMatchIn(o).map(_.group(1))
                                    d <- rDstPat.findFirstMatchIn(o).map(_.group(1))
                                    srcLabel <- varLabel.get(s)
                                    dstLabel <- varLabel.get(d)
                              } yield RhsEdgeSchema(l, srcLabel, dstLabel)
                        }
                  }
            }.toSeq
      } finally source.close()
      }

      private def readShinerOutputEdgePairs(spark: SparkSession, shinerOutputDir: String, label: String): DataFrame = {
      
      val labelDir = Paths.get(s"$shinerOutputDir/$label")
      val files = listDataFilesRecursive(labelDir)

      if (files.isEmpty) {
            import spark.implicits._
            Seq.empty[(Long, Long)].toDF("fromId", "toId")
      } else {
            files.map(f => readAuto(spark, f.toString))
            .reduce(_.unionByName(_))
            .select(col("fromId").cast("long").as("fromId"), col("toId").cast("long").as("toId"))
      }
      }

      private def readInputEdgePairs(
            spark: SparkSession, edgesPath: String, label: String,
            partitionFilter: Option[(String, String, Int)]
      ): DataFrame = {
            var df = spark.read.format("parquet").load(edgesPath).filter(col("label") === label)
            partitionFilter.foreach { case (srcPartCol, dstPartCol, p) =>df = df.filter(col(srcPartCol) === p && col(dstPartCol) === p)}
            df.select(col("fromId").cast("long").as("fromId"), col("toId").cast("long").as("toId"))
      }

  
      case class NewEdgeSource(edgesInputPath: String, partitionFilter: Option[(String, String, Int)], shinerOutputDir: String)

      def computeTypeValidNewEdges(
            spark: SparkSession,
            constraintsJsonl: String,
            nodesInputPath: String,
            nodeIdCol: String,
            nodeLabelCol: String,
            sources: Seq[NewEdgeSource]
      ): Long = {
            val schemas = parseRhsEdgeSchemas(constraintsJsonl)
            if (schemas.isEmpty) return -1L


            val fromLabels = spark.read.format("parquet").load(nodesInputPath)
                  .select(col(nodeIdCol).cast("long").as("fromId"), col(nodeLabelCol).as("fromLabel"))
            
            val toLabels = spark.read.format("parquet").load(nodesInputPath)
                  .select(col(nodeIdCol).cast("long").as("toId"), col(nodeLabelCol).as("toLabel"))

            schemas.map { schema =>
                  val perSourceNew = sources.map { src =>
                        val inputEdges = readInputEdgePairs(spark, src.edgesInputPath, schema.edgeLabel, src.partitionFilter)
                        val outputEdges = readShinerOutputEdgePairs(spark, src.shinerOutputDir, schema.edgeLabel)
                        outputEdges.exceptAll(inputEdges)
                  }
                  val unioned = perSourceNew.reduce(_.union(_)).distinct()

                  unioned
                        .join(fromLabels, Seq("fromId"), "inner")
                        .join(toLabels, Seq("toId"), "inner")
                        .filter(col("fromLabel") === schema.expectedSrcLabel && col("toLabel") === schema.expectedDstLabel)
                        .count()
            }.sum
      }

      private def listImmediateSubdirs(path: Path): Seq[Path] = {
            if (!Files.exists(path) || !Files.isDirectory(path)) 
                  return Seq.empty


            val stream = Files.list(path)
            try {
                  stream.iterator().asScala
                        .filter(Files.isDirectory(_))
                        .toSeq
                        .sortBy(_.getFileName.toString)
            } finally {
                  stream.close()
            }
      }

      private def listDataFilesRecursive(dir: Path): Seq[Path] = {
            if (!Files.exists(dir) || !Files.isDirectory(dir)) 
                  return Seq.empty


            Files.walk(dir).iterator().asScala
                  .filter(Files.isRegularFile(_))
                  .filter { p =>
                        val name = p.getFileName.toString.toLowerCase
                        !name.startsWith(".") &&
                        !name.startsWith("_") &&
                        !name.endsWith(".crc") &&
                        !name.endsWith(".success")
                  }
                  .toSeq
                  .sortBy(_.toString)
      }

      private def readAuto(spark: SparkSession, path: String): DataFrame = {
            val lower = path.toLowerCase

            if (lower.endsWith(".json")) {
                  spark.read.json(path)

            } else if (lower.endsWith(".jsonl")) {
                  spark.read.json(path)

            } else if (lower.endsWith(".csv")) {
                  spark.read.option("header", "true").csv(path)

            } else if (lower.endsWith(".parquet")) {
                  spark.read.format("parquet").load(path)

            } else {
                  try {
                        spark.read.option("multiLine", "true").json(path)
                  } catch {

                        case _: Throwable =>

                        try {
                        spark.read.format("parquet").load(path)

                        } catch {
                              case _: Throwable => spark.read.option("header", "true").csv(path)
                        }
                  }
            }
      }

      private def countAnyPath(spark: SparkSession, path: String): Long =
            safeCount(readAuto(spark, path))

      private def countFolderContents(spark: SparkSession, dir: Path): Long = {
            val files = listDataFilesRecursive(dir)
            if (files.isEmpty) 0L
            else files.map(f => countAnyPath(spark, f.toString)).sum
      }

      private def normalizeName(s: String): String =s.trim.toLowerCase.replaceAll("[_\\-\\s]+", "")

      private def partitionDirMatches(name: String, partitionId: Int): Boolean = {
            val n = normalizeName(name)
            val pid = partitionId.toString

            n == pid ||
            n == s"part$pid" ||
            n == s"part=$pid" ||
            n == s"partition$pid" ||
            n == s"partition=$pid" ||
            n == s"p$pid"
      }

      private def containsLabelFolders(
            dir: Path,
            nodeLabels: Set[String],
            edgeLabels: Set[String]

      ): Boolean = {
            val allowed = (nodeLabels ++ edgeLabels).map(normalizeName)
            listImmediateSubdirs(dir).exists { sub =>
            allowed.contains(normalizeName(sub.getFileName.toString))
            }
      }

      private def resolveLabelRoot(
            shinerOutputDir: String,
            nodeLabels: Set[String],
            edgeLabels: Set[String],
            partitionId: Option[Int]

      ): Path = {

            val root = Paths.get(shinerOutputDir)

            if (!Files.exists(root) || !Files.isDirectory(root)) {
                        throw new RuntimeException(s"shiner_output directory does not exist: $shinerOutputDir")
            }

            if (containsLabelFolders(root, nodeLabels, edgeLabels)) {
                        return root
            }

            partitionId match {
                  case Some(pid) =>
                  val subdirs = listImmediateSubdirs(root)
                  val matchedPartitionDir = subdirs.find { d =>
                        partitionDirMatches(d.getFileName.toString, pid)
                  }

                  matchedPartitionDir match {
                        case Some(partDir) if containsLabelFolders(partDir, nodeLabels, edgeLabels) =>
                        partDir

                        case Some(partDir) =>
                        throw new RuntimeException(
                        s"Found partition folder '${partDir.toString}' but it does not contain label folders for partition $pid"
                        )

                        case None =>
                        throw new RuntimeException(
                        s"No partition folder matching partitionId=$pid found under $shinerOutputDir"
                        )
                  }

            case None =>
                  throw new RuntimeException(
                  s"No label folders found directly under $shinerOutputDir, and no partitionId was provided to resolve a partition-specific subfolder"
                  )
            }
      }



      private def countLabelFoldersDirectly(
            spark: SparkSession,
            labelRootDir: Path,
            nodeLabels: Set[String],
            edgeLabels: Set[String]
      ): GraphCounts = {


      val subdirs = listImmediateSubdirs(labelRootDir)
      if (subdirs.isEmpty) {
            throw new RuntimeException(s"No subdirectories found under label root: $labelRootDir")
      }

      val normalizedNodeLabels = nodeLabels.map(normalizeName)
      val normalizedEdgeLabels = edgeLabels.map(normalizeName)

      var nodeCount = 0L
      var edgeCount = 0L

      for (subdir <- subdirs) {
            val folderName = subdir.getFileName.toString.trim
            val folderNorm = normalizeName(folderName)
            val count = countFolderContents(spark, subdir)

            if (normalizedNodeLabels.contains(folderNorm)) {
                  nodeCount += count
            } else if (normalizedEdgeLabels.contains(folderNorm)) {
                  edgeCount += count
            } else {
                  println(s"[WARN] Skipping unknown folder in SHINER output: ${subdir.toString}")
            }
      }

      GraphCounts(nodeCount = nodeCount, edgeCount = edgeCount)
}


      def countShinerOutputWholeByLabels(
            spark: SparkSession,
            shinerOutputDir: String,
            nodeLabels: Set[String],
            edgeLabels: Set[String]

      ): GraphCounts = {
      val labelRoot = resolveLabelRoot(
            shinerOutputDir = shinerOutputDir,
            nodeLabels = nodeLabels,
            edgeLabels = edgeLabels,
            partitionId = None
      )

      countLabelFoldersDirectly(
            spark = spark,
            labelRootDir = labelRoot,
            nodeLabels = nodeLabels,
            edgeLabels = edgeLabels
      )
      }

      def countShinerOutputPartitionByLabels(
            spark: SparkSession,
            shinerOutputDir: String,
            nodeLabels: Set[String],
            edgeLabels: Set[String],
            partitionId: Int

      ): GraphCounts = {
            val labelRoot = resolveLabelRoot(
                  shinerOutputDir = shinerOutputDir,
                  nodeLabels = nodeLabels,
                  edgeLabels = edgeLabels,
                  partitionId = Some(partitionId)
            )

            countLabelFoldersDirectly(
                  spark = spark,
                  labelRootDir = labelRoot,
                  nodeLabels = nodeLabels,
                  edgeLabels = edgeLabels
            )
      }

      def resolveAfterCountsFromShinerOutputWhole(
            spark: SparkSession,
            shinerOutputDir: String,
            nodeLabels: Set[String],
            edgeLabels: Set[String]


      ): AfterCountsResult = {

            val root = Paths.get(shinerOutputDir)
            if (!Files.exists(root) || !Files.isDirectory(root)) {
                  return AfterCountsResult(
                  after = GraphCounts(0L, 0L),
                  closureComputed = false,
                  closureSource = s"missing:$shinerOutputDir"
                  )
            }

            val counts = countShinerOutputWholeByLabels(
                  spark = spark,
                  shinerOutputDir = shinerOutputDir,
                  nodeLabels = nodeLabels,
                  edgeLabels = edgeLabels
            )

            AfterCountsResult(
                  after = counts,
                  closureComputed = true,
                  closureSource = s"shiner_output:$shinerOutputDir"
            )
      }


      def resolveAfterCountsFromShinerOutputPartition(
            spark: SparkSession,
            shinerOutputDir: String,
            nodeLabels: Set[String],
            edgeLabels: Set[String],
            partitionId: Int

      ): AfterCountsResult = {

      val root = Paths.get(shinerOutputDir)
      if (!Files.exists(root) || !Files.isDirectory(root)) {
            return AfterCountsResult(
                  after = GraphCounts(0L, 0L),
                  closureComputed = false,
                  closureSource = s"missing:$shinerOutputDir"
            )
      }

      val counts = countShinerOutputPartitionByLabels(
            spark = spark,
            shinerOutputDir = shinerOutputDir,
            nodeLabels = nodeLabels,
            edgeLabels = edgeLabels,
            partitionId = partitionId
      )

      AfterCountsResult(
            after = counts,
            closureComputed = true,
            closureSource = s"shiner_output:$shinerOutputDir:partition=$partitionId"
      )
      }

      def resolveAfterCountsFromShinerOutput(
            spark: SparkSession,
            shinerOutputDir: String,
            nodeLabels: Set[String],
            edgeLabels: Set[String],
            partitionId: Option[Int] = None


      ): AfterCountsResult = {
            partitionId match {
                  case Some(pid) =>resolveAfterCountsFromShinerOutputPartition(
                              spark = spark,
                              shinerOutputDir = shinerOutputDir,
                              nodeLabels = nodeLabels,
                              edgeLabels = edgeLabels,
                              partitionId = pid
                  )

                  case None =>resolveAfterCountsFromShinerOutputWhole(
                              spark = spark,
                              shinerOutputDir = shinerOutputDir,
                              nodeLabels = nodeLabels,
                              edgeLabels = edgeLabels
                  )
            }
      }

      private def hopCsvHeader: String = (1 to 4).map { h =>
            val p = if (h == 4) "hop4plus" else s"hop$h"
            s"${p}_count,${p}_completed,${p}_timedOut,${p}_seconds,${p}_ggdIds"

      }.mkString(",")


      private def hopCsvValues(hopBreakdown: Seq[HopSummary]): String = {
            val byGroup = hopBreakdown.groupBy(h => if (h.hop >= 4) 4 else h.hop)

            (1 to 4).map { h => byGroup.get(h) match {
                  case Some(summaries) =>
                        val count     = summaries.map(_.ggdCount).sum
                        val completed = summaries.map(_.completedCount).sum
                        val timedOut  = summaries.map(_.timedOutCount).sum
                        val seconds   = summaries.map(_.totalRuntimeSeconds).sum
                        val ids       = summaries.flatMap(_.ggdIndices).sorted.distinct.mkString(";")
                        s"$count,$completed,$timedOut,${"%.3f".format(seconds)},$ids"

                  case None =>
                        "0,0,0,0.000,"
            }

            }.mkString(",")
      }

      def computeRunMetrics(
            mode: String,
            dataset: String = "",
            kLabel: String = "",
            runtimeSeconds: Double,
            rawRuntimeSeconds: Double = 0.0,
            engineStartupOverheadSeconds: Double = 0.0,
            schedulingDelaySeconds: Double = -1.0,
            before: GraphCounts,
            after: GraphCounts,
            exitCode: Int,
            closureComputed: Boolean,
            closureSource: String,
            hopBreakdown: Seq[HopSummary] = Seq.empty,
            typeValidNewEdges: Long = -1L,
            closureRoundsRun: Int = 1,
            closureConverged: Boolean = true

      ): RunMetrics = {
            val effectiveAfter = if (closureComputed) after else before

            val newNodes = effectiveAfter.nodeCount - before.nodeCount
            val newEdges = effectiveAfter.edgeCount - before.edgeCount

            val nodeGrowthPct =
                  if (before.nodeCount == 0) 0.0
                  else (newNodes.toDouble / before.nodeCount.toDouble) * 100.0

            val edgeGrowthPct =
                  if (before.edgeCount == 0) 0.0
                  else (newEdges.toDouble / before.edgeCount.toDouble) * 100.0

            RunMetrics(
                  mode = mode,
                  dataset = dataset,
                  kLabel = kLabel,
                  runtimeSeconds = runtimeSeconds,
                  rawRuntimeSeconds = if (rawRuntimeSeconds > 0) rawRuntimeSeconds else runtimeSeconds,
                  engineStartupOverheadSeconds = engineStartupOverheadSeconds,
                  schedulingDelaySeconds = schedulingDelaySeconds,
                  inputNodes = before.nodeCount,
                  inputEdges = before.edgeCount,
                  outputNodes = effectiveAfter.nodeCount,
                  outputEdges = effectiveAfter.edgeCount,
                  newNodes = newNodes,
                  newEdges = newEdges,
                  nodeGrowthPercent = nodeGrowthPct,
                  edgeGrowthPercent = edgeGrowthPct,
                  reasoningExitCode = exitCode,
                  closureComputed = closureComputed,
                  closureSource = closureSource,
                  violationCount = math.max(0L, newNodes + newEdges),
                  timestamp = LocalDateTime.now().format(TsFmt),
                  hopBreakdown = hopBreakdown,
                  typeValidNewEdges = typeValidNewEdges,
                  closureRoundsRun = closureRoundsRun,
                  closureConverged = closureConverged
            )
      }

      def buildComparisonMetrics(
            whole: RunMetrics,
            partitionTotal: RunMetrics

      ): ComparisonMetrics = {

            val runtimeDiff = partitionTotal.runtimeSeconds - whole.runtimeSeconds
            val runtimeRatio =
                  if (whole.runtimeSeconds == 0.0) 0.0
                  else partitionTotal.runtimeSeconds / whole.runtimeSeconds

            val nodeLoss = whole.newNodes - partitionTotal.newNodes
            val edgeLoss = whole.newEdges - partitionTotal.newEdges

            val nodeRetentionPct =
                  if (whole.newNodes == 0) {
                        if (partitionTotal.newNodes == 0) 100.0 else 0.0
                  } else {
                        (partitionTotal.newNodes.toDouble / whole.newNodes.toDouble) * 100.0
                  }

            val edgeRetentionPct =
                  if (whole.newEdges == 0) {
                        if (partitionTotal.newEdges == 0) 100.0 else 0.0
                  } else {
                        (partitionTotal.newEdges.toDouble / whole.newEdges.toDouble) * 100.0
                  }


            val wholeViolations     = whole.violationCount.toDouble
            val partitionViolations = partitionTotal.violationCount.toDouble

            val constraintPreservationRatio =
                  if (wholeViolations == 0.0) {
                        if (partitionViolations == 0.0) 1.0 
                        else 0.0

                  } else {
                         math.min(1.0, partitionViolations / wholeViolations)
                  }



            ComparisonMetrics(
                  wholeMode = whole.mode,
                  partitionMode = partitionTotal.mode,
                  wholeRuntimeSeconds = whole.runtimeSeconds,
                  partitionTotalRuntimeSeconds = partitionTotal.runtimeSeconds,
                  runtimeDifferenceSeconds = runtimeDiff,
                  runtimeRatio = runtimeRatio,
                  wholeNewNodes = whole.newNodes,
                  partitionTotalNewNodes = partitionTotal.newNodes,
                  nodeClosureLoss = nodeLoss,
                  nodeClosureRetentionPercent = nodeRetentionPct,
                  wholeNewEdges = whole.newEdges,
                  partitionTotalNewEdges = partitionTotal.newEdges,
                  edgeClosureLoss = edgeLoss,
                  edgeClosureRetentionPercent = edgeRetentionPct,
                  wholeClosureComputed = whole.closureComputed,
                  partitionClosureComputed = partitionTotal.closureComputed,
                  constraintPreservationRatio = constraintPreservationRatio,
                  timestamp = LocalDateTime.now().format(TsFmt)
            )
      }

      def writeComparisonJson(
            cmp: ComparisonMetrics,
            outputFile: String

      ): Unit = {
            val parent = Paths.get(outputFile).getParent
            if (parent != null && !Files.exists(parent)) Files.createDirectories(parent)

            val json = s"""{
                  |  "wholeMode": "${cmp.wholeMode}",
                  |  "partitionMode": "${cmp.partitionMode}",
                  |  "wholeRuntimeSeconds": ${"%.3f".format(cmp.wholeRuntimeSeconds)},
                  |  "partitionTotalRuntimeSeconds": ${"%.3f".format(cmp.partitionTotalRuntimeSeconds)},
                  |  "runtimeDifferenceSeconds": ${"%.3f".format(cmp.runtimeDifferenceSeconds)},
                  |  "runtimeRatio": ${"%.4f".format(cmp.runtimeRatio)},
                  |  "wholeNewNodes": ${cmp.wholeNewNodes},
                  |  "partitionTotalNewNodes": ${cmp.partitionTotalNewNodes},
                  |  "nodeClosureLoss": ${cmp.nodeClosureLoss},
                  |  "nodeClosureRetentionPercent": ${"%.4f".format(cmp.nodeClosureRetentionPercent)},
                  |  "wholeNewEdges": ${cmp.wholeNewEdges},
                  |  "partitionTotalNewEdges": ${cmp.partitionTotalNewEdges},
                  |  "edgeClosureLoss": ${cmp.edgeClosureLoss},
                  |  "edgeClosureRetentionPercent": ${"%.4f".format(cmp.edgeClosureRetentionPercent)},
                  |  "wholeClosureComputed": ${cmp.wholeClosureComputed},
                  |  "partitionClosureComputed": ${cmp.partitionClosureComputed},
                  |  "constraintPreservationRatio": ${"%.4f".format(cmp.constraintPreservationRatio)},
                  |  "timestamp": "${cmp.timestamp}"
                  |}
                  |""".stripMargin

            Files.write(
                  Paths.get(outputFile),
                  json.getBytes(StandardCharsets.UTF_8),
                  StandardOpenOption.CREATE,
                  StandardOpenOption.TRUNCATE_EXISTING,
                  StandardOpenOption.WRITE
            )
      }

      def writeComparisonRowCsv(
            cmp: ComparisonMetrics,
            outputFile: String

      ): Unit = {
            val parent = Paths.get(outputFile).getParent
            if (parent != null && !Files.exists(parent)) 
                  Files.createDirectories(parent)


            val header = "timestamp,wholeMode,partitionMode,wholeRuntimeSeconds,partitionTotalRuntimeSeconds,runtimeDifferenceSeconds,runtimeRatio,wholeNewNodes,partitionTotalNewNodes,nodeClosureLoss,nodeClosureRetentionPercent,wholeNewEdges,partitionTotalNewEdges,edgeClosureLoss,edgeClosureRetentionPercent,wholeClosureComputed,partitionClosureComputed,constraintPreservationRatio\n"
            val row = s"${cmp.timestamp},${cmp.wholeMode},${cmp.partitionMode},${"%.3f".format(cmp.wholeRuntimeSeconds)},${"%.3f".format(cmp.partitionTotalRuntimeSeconds)},${"%.3f".format(cmp.runtimeDifferenceSeconds)},${"%.4f".format(cmp.runtimeRatio)},${cmp.wholeNewNodes},${cmp.partitionTotalNewNodes},${cmp.nodeClosureLoss},${"%.4f".format(cmp.nodeClosureRetentionPercent)},${cmp.wholeNewEdges},${cmp.partitionTotalNewEdges},${cmp.edgeClosureLoss},${"%.4f".format(cmp.edgeClosureRetentionPercent)},${cmp.wholeClosureComputed},${cmp.partitionClosureComputed},${"%.4f".format(cmp.constraintPreservationRatio)}\n"

            Files.write(
                  Paths.get(outputFile),
                  (header + row).getBytes(StandardCharsets.UTF_8),
                  StandardOpenOption.CREATE,
                  StandardOpenOption.TRUNCATE_EXISTING,
                  StandardOpenOption.WRITE
            )
      }

      def appendComparisonCsv(
            cmp: ComparisonMetrics,
            csvFile: String

      ): Unit = {
            val parent = Paths.get(csvFile).getParent
            if (parent != null && !Files.exists(parent)) 
                  Files.createDirectories(parent)

            val header = "timestamp,wholeMode,partitionMode,wholeRuntimeSeconds,partitionTotalRuntimeSeconds,runtimeDifferenceSeconds,runtimeRatio,wholeNewNodes,partitionTotalNewNodes,nodeClosureLoss,nodeClosureRetentionPercent,wholeNewEdges,partitionTotalNewEdges,edgeClosureLoss,edgeClosureRetentionPercent,wholeClosureComputed,partitionClosureComputed,constraintPreservationRatio\n"
            val row = s"${cmp.timestamp},${cmp.wholeMode},${cmp.partitionMode},${"%.3f".format(cmp.wholeRuntimeSeconds)},${"%.3f".format(cmp.partitionTotalRuntimeSeconds)},${"%.3f".format(cmp.runtimeDifferenceSeconds)},${"%.4f".format(cmp.runtimeRatio)},${cmp.wholeNewNodes},${cmp.partitionTotalNewNodes},${cmp.nodeClosureLoss},${"%.4f".format(cmp.nodeClosureRetentionPercent)},${cmp.wholeNewEdges},${cmp.partitionTotalNewEdges},${cmp.edgeClosureLoss},${"%.4f".format(cmp.edgeClosureRetentionPercent)},${cmp.wholeClosureComputed},${cmp.partitionClosureComputed},${"%.4f".format(cmp.constraintPreservationRatio)}\n"

            val path = Paths.get(csvFile)
            val existsAlready = Files.exists(path)

            if (!existsAlready) {
                  Files.write(path,
                        (header + row).getBytes(StandardCharsets.UTF_8),
                        StandardOpenOption.CREATE,
                        StandardOpenOption.WRITE
                  )

            } else {
                  Files.write(path,
                        row.getBytes(StandardCharsets.UTF_8),
                        StandardOpenOption.APPEND
                  )
            }
      }

      def writeMetricsJson(metrics: RunMetrics, outputFile: String): Unit = {
            val parent = Paths.get(outputFile).getParent
            
            if (parent != null && !Files.exists(parent)) 
                  Files.createDirectories(parent)

            val hopBreakdownJson = 
            if (metrics.hopBreakdown.isEmpty) "[]" 
            else {
                  val entries = metrics.hopBreakdown.map { h => s"""    {"hop":${h.hop},"ggdCount":${h.ggdCount},"completedCount":${h.completedCount},"timedOutCount":${h.timedOutCount},"totalRuntimeSeconds":${"%.3f".format(h.totalRuntimeSeconds)},"ggdIndices":[${h.ggdIndices.mkString(",")}]}"""
                  }.mkString(",\n") 

                  s"[\n$entries\n  ]"
            }


            val json = s"""{
                  |  "mode": "${metrics.mode}",
                  |  "dataset": "${metrics.dataset}",
                  |  "kLabel": "${metrics.kLabel}",
                  |  "runtimeSeconds": ${"%.3f".format(metrics.runtimeSeconds)},
                  |  "rawRuntimeSeconds": ${"%.3f".format(metrics.rawRuntimeSeconds)},
                  |  "engineStartupOverheadSeconds": ${"%.3f".format(metrics.engineStartupOverheadSeconds)},
                  |  "schedulingDelaySeconds": ${"%.3f".format(metrics.schedulingDelaySeconds)},
                  |  "inputNodes": ${metrics.inputNodes},
                  |  "inputEdges": ${metrics.inputEdges},
                  |  "outputNodes": ${metrics.outputNodes},
                  |  "outputEdges": ${metrics.outputEdges},
                  |  "newNodes": ${metrics.newNodes},
                  |  "newEdges": ${metrics.newEdges},
                  |  "nodeGrowthPercent": ${"%.4f".format(metrics.nodeGrowthPercent)},
                  |  "edgeGrowthPercent": ${"%.4f".format(metrics.edgeGrowthPercent)},
                  |  "reasoningExitCode": ${metrics.reasoningExitCode},
                  |  "closureComputed": ${metrics.closureComputed},
                  |  "closureSource": "${metrics.closureSource}",
                  |  "closureRoundsRun": ${metrics.closureRoundsRun},
                  |  "closureConverged": ${metrics.closureConverged},
                  |  "violationCount": ${metrics.violationCount},
                  |  "typeValidNewEdges": ${metrics.typeValidNewEdges},
                  |  "timestamp": "${metrics.timestamp}",
                  |  "hopBreakdown": $hopBreakdownJson
                  |}
                  |""".stripMargin

            Files.write(
                  Paths.get(outputFile),
                  json.getBytes(StandardCharsets.UTF_8),
                  StandardOpenOption.CREATE,
                  StandardOpenOption.TRUNCATE_EXISTING,
                  StandardOpenOption.WRITE
            )
      }

      def writeMetricsRowCsv(metrics: RunMetrics, outputFile: String): Unit = {
            val parent = Paths.get(outputFile).getParent
            if (parent != null && !Files.exists(parent)) 
                  Files.createDirectories(parent)


            val header = s"timestamp,mode,runtimeSeconds,inputNodes,inputEdges,outputNodes,outputEdges,newNodes,newEdges,nodeGrowthPercent,edgeGrowthPercent,reasoningExitCode,closureComputed,closureSource,dataset,kLabel,${hopCsvHeader},typeValidNewEdges\n"
            val row = s"${metrics.timestamp},${metrics.mode},${"%.3f".format(metrics.runtimeSeconds)},${metrics.inputNodes},${metrics.inputEdges},${metrics.outputNodes},${metrics.outputEdges},${metrics.newNodes},${metrics.newEdges},${"%.4f".format(metrics.nodeGrowthPercent)},${"%.4f".format(metrics.edgeGrowthPercent)},${metrics.reasoningExitCode},${metrics.closureComputed},${metrics.closureSource},${metrics.dataset},${metrics.kLabel},${hopCsvValues(metrics.hopBreakdown)},${metrics.typeValidNewEdges}\n"

            Files.write(
                  Paths.get(outputFile),
                  (header + row).getBytes(StandardCharsets.UTF_8),
                  StandardOpenOption.CREATE,
                  StandardOpenOption.TRUNCATE_EXISTING,
                  StandardOpenOption.WRITE
            )
      }

      def appendMetricsCsv(metrics: RunMetrics, csvFile: String): Unit = {
            val parent = Paths.get(csvFile).getParent

            if (parent != null && !Files.exists(parent)) 
                  Files.createDirectories(parent)

            val header = s"timestamp,mode,runtimeSeconds,inputNodes,inputEdges,outputNodes,outputEdges,newNodes,newEdges,nodeGrowthPercent,edgeGrowthPercent,reasoningExitCode,closureComputed,closureSource,dataset,kLabel,${hopCsvHeader},typeValidNewEdges\n"
            val row = s"${metrics.timestamp},${metrics.mode},${"%.3f".format(metrics.runtimeSeconds)},${metrics.inputNodes},${metrics.inputEdges},${metrics.outputNodes},${metrics.outputEdges},${metrics.newNodes},${metrics.newEdges},${"%.4f".format(metrics.nodeGrowthPercent)},${"%.4f".format(metrics.edgeGrowthPercent)},${metrics.reasoningExitCode},${metrics.closureComputed},${metrics.closureSource},${metrics.dataset},${metrics.kLabel},${hopCsvValues(metrics.hopBreakdown)},${metrics.typeValidNewEdges}\n"

            val path = Paths.get(csvFile)
            val existsAlready = Files.exists(path)

            if (!existsAlready) {
                  Files.write(path,
                  (header + row).getBytes(StandardCharsets.UTF_8),
                  StandardOpenOption.CREATE,
                  StandardOpenOption.WRITE
                  )
            } else {
                  Files.write(path,
                  row.getBytes(StandardCharsets.UTF_8),
                  StandardOpenOption.APPEND
                  )
            }
      }

      def parseRunMetricsJson(jsonPath: String): RunMetrics = {
            val source = scala.io.Source.fromFile(jsonPath)
            val text =
                  try source.mkString
                  finally source.close()

            def extractString(key: String): String = {
                  val pattern = ("\"" + key + "\"\\s*:\\s*\"([^\"]*)\"").r
                  pattern.findFirstMatchIn(text).map(_.group(1)).getOrElse(throw new RuntimeException(s"Missing string key '$key' in $jsonPath"))
            }

            def extractLong(key: String): Long = {
                  val pattern = ("\"" + key + "\"\\s*:\\s*(-?\\d+)").r
                  pattern.findFirstMatchIn(text).map(_.group(1).toLong).getOrElse(throw new RuntimeException(s"Missing long key '$key' in $jsonPath"))
            }

            def extractDouble(key: String): Double = {
                  val pattern = ("\"" + key + "\"\\s*:\\s*(-?\\d+(?:\\.\\d+)?)").r
                  pattern.findFirstMatchIn(text).map(_.group(1).toDouble).getOrElse(throw new RuntimeException(s"Missing double key '$key' in $jsonPath"))
            }

            def extractBoolean(key: String): Boolean = {
                  val pattern = ("\"" + key + "\"\\s*:\\s*(true|false)").r
                  pattern.findFirstMatchIn(text).map(_.group(1).toBoolean).getOrElse(throw new RuntimeException(s"Missing boolean key '$key' in $jsonPath"))
            }

            RunMetrics(
                  mode = extractString("mode"),
                  dataset = Try(extractString("dataset")).getOrElse(""),
                  kLabel = Try(extractString("kLabel")).getOrElse(""),
                  runtimeSeconds = extractDouble("runtimeSeconds"),
                  rawRuntimeSeconds = Try(extractDouble("rawRuntimeSeconds")).getOrElse(0.0),
                  engineStartupOverheadSeconds = Try(extractDouble("engineStartupOverheadSeconds")).getOrElse(0.0),
                  schedulingDelaySeconds = Try(extractDouble("schedulingDelaySeconds")).getOrElse(-1.0),
                  inputNodes = extractLong("inputNodes"),
                  inputEdges = extractLong("inputEdges"),
                  outputNodes = extractLong("outputNodes"),
                  outputEdges = extractLong("outputEdges"),
                  newNodes = extractLong("newNodes"),
                  newEdges = extractLong("newEdges"),
                  nodeGrowthPercent = extractDouble("nodeGrowthPercent"),
                  edgeGrowthPercent = extractDouble("edgeGrowthPercent"),
                  reasoningExitCode = extractLong("reasoningExitCode").toInt,
                  closureComputed = extractBoolean("closureComputed"),
                  closureSource = extractString("closureSource"),
                  violationCount = Try(extractLong("violationCount")).getOrElse(0L),
                  timestamp = extractString("timestamp"),
                  hopBreakdown = Seq.empty,
                  typeValidNewEdges = Try(extractLong("typeValidNewEdges")).getOrElse(-1L),
                  closureRoundsRun = Try(extractLong("closureRoundsRun").toInt).getOrElse(1),
                  closureConverged = Try(extractBoolean("closureConverged")).getOrElse(true)
                  )
      }

      def latestMetricsJsonUnder(dir: String): Option[String] = {
            val root = Paths.get(dir)
            if (!Files.exists(root) || !Files.isDirectory(root)) 
                  return None

            val files = Files.walk(root).iterator().asScala
                  .filter(Files.isRegularFile(_))
                  .map(_.toString)
                  .filter(path => path.endsWith("/metrics.json") || path.endsWith("\\metrics.json"))
                  .toSeq

            if (files.isEmpty) 
                  None 
            else 
                  Some(files.max)
      }

      def writeRunInfoJson(
            outputFile: String,
            mode: String,
            partitionId: Option[Int],
            runId: String,
            experimentDir: String,
            nodesInputPath: String,
            edgesInputPath: String,
            shinerOutputDir: String

      ): Unit = {
            val parent = Paths.get(outputFile).getParent
            if (parent != null && !Files.exists(parent)) Files.createDirectories(parent)

            val partitionValue = partitionId.map(_.toString).getOrElse("null")

            val json = s"""{
                  |  "runId": "$runId",
                  |  "mode": "$mode",
                  |  "partitionId": $partitionValue,
                  |  "experimentDir": "$experimentDir",
                  |  "nodesInputPath": "$nodesInputPath",
                  |  "edgesInputPath": "$edgesInputPath",
                  |  "shinerOutputDir": "$shinerOutputDir"
                  |}
                  |""".stripMargin

            Files.write(
                  Paths.get(outputFile),
                  json.getBytes(StandardCharsets.UTF_8),
                  StandardOpenOption.CREATE,
                  StandardOpenOption.TRUNCATE_EXISTING,
                  StandardOpenOption.WRITE
            )
      }
}