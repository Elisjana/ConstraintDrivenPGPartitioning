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

  case class RunMetrics(
    mode: String,
    runtimeSeconds: Double,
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
    // Number of GGD violations fixed (= total new facts generated)
    violationCount: Long,
    timestamp: String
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

    // How many violations the partitioned approach detected vs whole graph (0-100%)
    constraintPreservationRatio: Double,

    timestamp: String
  )

  private val TsFmt = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
  private val RunFmt = DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss")

  def newRunId(): String =
    "run_" + LocalDateTime.now().format(RunFmt)

  def ensureDir(path: String): Unit = {
    val p = Paths.get(path)
    if (!Files.exists(p)) Files.createDirectories(p)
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
    val nodesDf = spark.read.format("parquet").load(nodesPath)
      .filter(col(nodePartitionCol) === partitionId)

    val edgesDf = spark.read.format("parquet").load(edgesPath)
      .filter(col(srcPartitionCol) === partitionId && col(dstPartitionCol) === partitionId)

    GraphCounts(
      nodeCount = safeCount(nodesDf),
      edgeCount = safeCount(edgesDf)
    )
  }

  def distinctNodeLabels(
      spark: SparkSession,
      nodesPath: String,
      nodeLabelCol: String
  ): Set[String] = {
    spark.read.format("parquet").load(nodesPath)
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
  ): Set[String] = {
    spark.read.format("parquet").load(edgesPath)
      .select(col(relTypeCol))
      .distinct()
      .collect()
      .flatMap(r => Option(r.get(0)).map(_.toString.trim))
      .filter(_.nonEmpty)
      .toSet
  }

  private def listImmediateSubdirs(path: Path): Seq[Path] = {
    if (!Files.exists(path) || !Files.isDirectory(path)) return Seq.empty
    // FIX: close the stream to prevent resource leak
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
    if (!Files.exists(dir) || !Files.isDirectory(dir)) return Seq.empty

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
      spark.read.option("multiLine", "true").json(path)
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
            case _: Throwable =>
              spark.read.option("header", "true").csv(path)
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

  private def normalizeName(s: String): String =
    s.trim.toLowerCase.replaceAll("[_\\-\\s]+", "")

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

  /**
    * Finds the directory that directly contains the label folders.
    *
    * Supported patterns:
    * 1) whole dataset:
    *      shiner_output/Person
    *      shiner_output/KNOWS
    *
    * 2) per partition with a parent folder:
    *      shiner_output/part=0/Person
    *      shiner_output/part=0/KNOWS
    *
    * 3) per partition when caller already passes the partition folder:
    *      .../part=0/Person
    *      .../part=0/KNOWS
    */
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

    // Case A: root itself already contains label folders
    if (containsLabelFolders(root, nodeLabels, edgeLabels)) {
      return root
    }

    // Case B: root contains partition subfolders and we want one partition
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

  /**
    * Whole dataset mode:
    * Reads label folders directly under shiner_output.
    */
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

  /**
    * Per partition mode:
    * Reads label folders from the correct partition under shiner_output,
    * without copying anything.
    *
    * This supports both:
    * - passing parent shiner_output that contains partition subdirs
    * - passing an already partition-specific shiner_output dir
    */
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

  /**
    * Backward-compatible generic method.
    * - if partitionId = None  => whole dataset mode
    * - if partitionId = Some  => per partition mode
    */
  def resolveAfterCountsFromShinerOutput(
      spark: SparkSession,
      shinerOutputDir: String,
      nodeLabels: Set[String],
      edgeLabels: Set[String],
      partitionId: Option[Int] = None
  ): AfterCountsResult = {
    partitionId match {
      case Some(pid) =>
        resolveAfterCountsFromShinerOutputPartition(
          spark = spark,
          shinerOutputDir = shinerOutputDir,
          nodeLabels = nodeLabels,
          edgeLabels = edgeLabels,
          partitionId = pid
        )
      case None =>
        resolveAfterCountsFromShinerOutputWhole(
          spark = spark,
          shinerOutputDir = shinerOutputDir,
          nodeLabels = nodeLabels,
          edgeLabels = edgeLabels
        )
    }
  }

  def computeRunMetrics(
      mode: String,
      runtimeSeconds: Double,
      before: GraphCounts,
      after: GraphCounts,
      exitCode: Int,
      closureComputed: Boolean,
      closureSource: String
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
      runtimeSeconds = runtimeSeconds,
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
      timestamp = LocalDateTime.now().format(TsFmt)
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

    // Constraint preservation ratio: fraction of whole-graph violations also
    // detected and fixed by the partitioned approach (0.0 – 1.0)
    val wholeViolations     = whole.violationCount.toDouble
    val partitionViolations = partitionTotal.violationCount.toDouble
    val constraintPreservationRatio =
      if (wholeViolations == 0.0) {
        if (partitionViolations == 0.0) 1.0 else 0.0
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

    val json =
      s"""{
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
    if (parent != null && !Files.exists(parent)) Files.createDirectories(parent)

    val header =
      "timestamp,wholeMode,partitionMode,wholeRuntimeSeconds,partitionTotalRuntimeSeconds,runtimeDifferenceSeconds,runtimeRatio,wholeNewNodes,partitionTotalNewNodes,nodeClosureLoss,nodeClosureRetentionPercent,wholeNewEdges,partitionTotalNewEdges,edgeClosureLoss,edgeClosureRetentionPercent,wholeClosureComputed,partitionClosureComputed,constraintPreservationRatio\n"

    val row =
      s"${cmp.timestamp},${cmp.wholeMode},${cmp.partitionMode},${"%.3f".format(cmp.wholeRuntimeSeconds)},${"%.3f".format(cmp.partitionTotalRuntimeSeconds)},${"%.3f".format(cmp.runtimeDifferenceSeconds)},${"%.4f".format(cmp.runtimeRatio)},${cmp.wholeNewNodes},${cmp.partitionTotalNewNodes},${cmp.nodeClosureLoss},${"%.4f".format(cmp.nodeClosureRetentionPercent)},${cmp.wholeNewEdges},${cmp.partitionTotalNewEdges},${cmp.edgeClosureLoss},${"%.4f".format(cmp.edgeClosureRetentionPercent)},${cmp.wholeClosureComputed},${cmp.partitionClosureComputed},${"%.4f".format(cmp.constraintPreservationRatio)}\n"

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
    if (parent != null && !Files.exists(parent)) Files.createDirectories(parent)

    val header =
      "timestamp,wholeMode,partitionMode,wholeRuntimeSeconds,partitionTotalRuntimeSeconds,runtimeDifferenceSeconds,runtimeRatio,wholeNewNodes,partitionTotalNewNodes,nodeClosureLoss,nodeClosureRetentionPercent,wholeNewEdges,partitionTotalNewEdges,edgeClosureLoss,edgeClosureRetentionPercent,wholeClosureComputed,partitionClosureComputed,constraintPreservationRatio\n"

    val row =
      s"${cmp.timestamp},${cmp.wholeMode},${cmp.partitionMode},${"%.3f".format(cmp.wholeRuntimeSeconds)},${"%.3f".format(cmp.partitionTotalRuntimeSeconds)},${"%.3f".format(cmp.runtimeDifferenceSeconds)},${"%.4f".format(cmp.runtimeRatio)},${cmp.wholeNewNodes},${cmp.partitionTotalNewNodes},${cmp.nodeClosureLoss},${"%.4f".format(cmp.nodeClosureRetentionPercent)},${cmp.wholeNewEdges},${cmp.partitionTotalNewEdges},${cmp.edgeClosureLoss},${"%.4f".format(cmp.edgeClosureRetentionPercent)},${cmp.wholeClosureComputed},${cmp.partitionClosureComputed},${"%.4f".format(cmp.constraintPreservationRatio)}\n"

    val path = Paths.get(csvFile)
    val existsAlready = Files.exists(path)

    if (!existsAlready) {
      Files.write(
        path,
        (header + row).getBytes(StandardCharsets.UTF_8),
        StandardOpenOption.CREATE,
        StandardOpenOption.WRITE
      )
    } else {
      Files.write(
        path,
        row.getBytes(StandardCharsets.UTF_8),
        StandardOpenOption.APPEND
      )
    }
  }

  def writeMetricsJson(metrics: RunMetrics, outputFile: String): Unit = {
    val parent = Paths.get(outputFile).getParent
    if (parent != null && !Files.exists(parent)) Files.createDirectories(parent)

    val json =
      s"""{
         |  "mode": "${metrics.mode}",
         |  "runtimeSeconds": ${"%.3f".format(metrics.runtimeSeconds)},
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
         |  "violationCount": ${metrics.violationCount},
         |  "timestamp": "${metrics.timestamp}"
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
    if (parent != null && !Files.exists(parent)) Files.createDirectories(parent)

    val header =
      "timestamp,mode,runtimeSeconds,inputNodes,inputEdges,outputNodes,outputEdges,newNodes,newEdges,nodeGrowthPercent,edgeGrowthPercent,reasoningExitCode,closureComputed,closureSource\n"

    val row =
      s"${metrics.timestamp},${metrics.mode},${"%.3f".format(metrics.runtimeSeconds)},${metrics.inputNodes},${metrics.inputEdges},${metrics.outputNodes},${metrics.outputEdges},${metrics.newNodes},${metrics.newEdges},${"%.4f".format(metrics.nodeGrowthPercent)},${"%.4f".format(metrics.edgeGrowthPercent)},${metrics.reasoningExitCode},${metrics.closureComputed},${metrics.closureSource}\n"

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
    if (parent != null && !Files.exists(parent)) Files.createDirectories(parent)

    val header =
      "timestamp,mode,runtimeSeconds,inputNodes,inputEdges,outputNodes,outputEdges,newNodes,newEdges,nodeGrowthPercent,edgeGrowthPercent,reasoningExitCode,closureComputed,closureSource\n"

    val row =
      s"${metrics.timestamp},${metrics.mode},${"%.3f".format(metrics.runtimeSeconds)},${metrics.inputNodes},${metrics.inputEdges},${metrics.outputNodes},${metrics.outputEdges},${metrics.newNodes},${metrics.newEdges},${"%.4f".format(metrics.nodeGrowthPercent)},${"%.4f".format(metrics.edgeGrowthPercent)},${metrics.reasoningExitCode},${metrics.closureComputed},${metrics.closureSource}\n"

    val path = Paths.get(csvFile)
    val existsAlready = Files.exists(path)

    if (!existsAlready) {
      Files.write(
        path,
        (header + row).getBytes(StandardCharsets.UTF_8),
        StandardOpenOption.CREATE,
        StandardOpenOption.WRITE
      )
    } else {
      Files.write(
        path,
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
      pattern.findFirstMatchIn(text).map(_.group(1))
        .getOrElse(throw new RuntimeException(s"Missing string key '$key' in $jsonPath"))
    }

    def extractLong(key: String): Long = {
      val pattern = ("\"" + key + "\"\\s*:\\s*(-?\\d+)").r
      pattern.findFirstMatchIn(text).map(_.group(1).toLong)
        .getOrElse(throw new RuntimeException(s"Missing long key '$key' in $jsonPath"))
    }

    def extractDouble(key: String): Double = {
      val pattern = ("\"" + key + "\"\\s*:\\s*(-?\\d+(?:\\.\\d+)?)").r
      pattern.findFirstMatchIn(text).map(_.group(1).toDouble)
        .getOrElse(throw new RuntimeException(s"Missing double key '$key' in $jsonPath"))
    }

    def extractBoolean(key: String): Boolean = {
      val pattern = ("\"" + key + "\"\\s*:\\s*(true|false)").r
      pattern.findFirstMatchIn(text).map(_.group(1).toBoolean)
        .getOrElse(throw new RuntimeException(s"Missing boolean key '$key' in $jsonPath"))
    }

    RunMetrics(
      mode = extractString("mode"),
      runtimeSeconds = extractDouble("runtimeSeconds"),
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
      timestamp = extractString("timestamp")
    )
  }

  def latestMetricsJsonUnder(dir: String): Option[String] = {
    val root = Paths.get(dir)
    if (!Files.exists(root) || !Files.isDirectory(root)) return None

    val files = Files.walk(root).iterator().asScala
      .filter(Files.isRegularFile(_))
      .map(_.toString)
      .filter(path => path.endsWith("/metrics.json") || path.endsWith("\\metrics.json"))
      .toSeq

    if (files.isEmpty) None else Some(files.max)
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

    val json =
      s"""{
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