package shinerModule

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.col

import java.nio.file.{Files, Paths, Path, StandardOpenOption}
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import scala.collection.JavaConverters._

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
    timestamp: String
  )

  def newRunId(): String =
    "run_" + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss"))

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
    val nodesDf = spark.read.parquet(nodesPath)
    val edgesDf = spark.read.parquet(edgesPath)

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
    val nodesDf = spark.read.parquet(nodesPath)
      .filter(col(nodePartitionCol) === partitionId)

    val edgesDf = spark.read.parquet(edgesPath)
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
    spark.read.parquet(nodesPath)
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
    spark.read.parquet(edgesPath)
      .select(col(relTypeCol))
      .distinct()
      .collect()
      .flatMap(r => Option(r.get(0)).map(_.toString.trim))
      .filter(_.nonEmpty)
      .toSet
  }

  private def listImmediateSubdirs(path: String): Seq[Path] = {
    val root = Paths.get(path)
    if (!Files.exists(root) || !Files.isDirectory(root)) return Seq.empty
    Files.list(root).iterator().asScala.filter(Files.isDirectory(_)).toSeq
  }

  private def listDataFilesRecursive(dir: Path): Seq[Path] = {
    if (!Files.exists(dir) || !Files.isDirectory(dir)) return Seq.empty

    Files.walk(dir).iterator().asScala
      .filter(Files.isRegularFile(_))
      .filter { p =>
        val name = p.getFileName.toString.toLowerCase
        !name.startsWith(".") && !name.startsWith("_")
      }
      .toSeq
  }

  private def readAuto(spark: SparkSession, path: String): DataFrame = {
      val lower = path.toLowerCase

      if (lower.endsWith(".json")) {
        spark.read.option("multiLine", "true").json(path)
      } else if (lower.endsWith(".csv")) {
        spark.read.option("header", "true").csv(path)
      } else if (lower.endsWith(".parquet")) {
        spark.read.parquet(path)
      } else {
          try {
            spark.read.option("multiLine", "true").json(path)
          } catch {
            case _: Throwable =>
              try {
                spark.read.parquet(path)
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

  def countShinerOutputByLabels(
      spark: SparkSession,
      shinerOutputDir: String,
      nodeLabels: Set[String],
      edgeLabels: Set[String]
  ): GraphCounts = {

    val subdirs = listImmediateSubdirs(shinerOutputDir)
    if (subdirs.isEmpty) {
      throw new RuntimeException(s"No label folders found under shiner_output: $shinerOutputDir")
    }

    var nodeCount = 0L
    var edgeCount = 0L

    for (subdir <- subdirs) {
      val folderName = subdir.getFileName.toString.trim
      val count = countFolderContents(spark, subdir)

      if (nodeLabels.contains(folderName)) {
        nodeCount += count
      } else if (edgeLabels.contains(folderName)) {
        edgeCount += count
      } else {
        println(s"[WARN] Skipping unknown folder in shiner_output: $folderName")
      }
    }

    GraphCounts(nodeCount = nodeCount, edgeCount = edgeCount)
  }

  def resolveAfterCountsFromShinerOutput(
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

    val counts = countShinerOutputByLabels(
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
      timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
    )
  }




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

    timestamp: String
  )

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

      timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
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
          |  "timestamp": "${cmp.timestamp}"
          |}
          |""".stripMargin

      Files.write(
        Paths.get(outputFile),
        json.getBytes("UTF-8"),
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
        "timestamp,wholeMode,partitionMode,wholeRuntimeSeconds,partitionTotalRuntimeSeconds,runtimeDifferenceSeconds,runtimeRatio,wholeNewNodes,partitionTotalNewNodes,nodeClosureLoss,nodeClosureRetentionPercent,wholeNewEdges,partitionTotalNewEdges,edgeClosureLoss,edgeClosureRetentionPercent,wholeClosureComputed,partitionClosureComputed\n"

      val row =
        s"${cmp.timestamp},${cmp.wholeMode},${cmp.partitionMode},${"%.3f".format(cmp.wholeRuntimeSeconds)},${"%.3f".format(cmp.partitionTotalRuntimeSeconds)},${"%.3f".format(cmp.runtimeDifferenceSeconds)},${"%.4f".format(cmp.runtimeRatio)},${cmp.wholeNewNodes},${cmp.partitionTotalNewNodes},${cmp.nodeClosureLoss},${"%.4f".format(cmp.nodeClosureRetentionPercent)},${cmp.wholeNewEdges},${cmp.partitionTotalNewEdges},${cmp.edgeClosureLoss},${"%.4f".format(cmp.edgeClosureRetentionPercent)},${cmp.wholeClosureComputed},${cmp.partitionClosureComputed}\n"

      Files.write(
        Paths.get(outputFile),
        (header + row).getBytes("UTF-8"),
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
        "timestamp,wholeMode,partitionMode,wholeRuntimeSeconds,partitionTotalRuntimeSeconds,runtimeDifferenceSeconds,runtimeRatio,wholeNewNodes,partitionTotalNewNodes,nodeClosureLoss,nodeClosureRetentionPercent,wholeNewEdges,partitionTotalNewEdges,edgeClosureLoss,edgeClosureRetentionPercent,wholeClosureComputed,partitionClosureComputed\n"

      val row =
        s"${cmp.timestamp},${cmp.wholeMode},${cmp.partitionMode},${"%.3f".format(cmp.wholeRuntimeSeconds)},${"%.3f".format(cmp.partitionTotalRuntimeSeconds)},${"%.3f".format(cmp.runtimeDifferenceSeconds)},${"%.4f".format(cmp.runtimeRatio)},${cmp.wholeNewNodes},${cmp.partitionTotalNewNodes},${cmp.nodeClosureLoss},${"%.4f".format(cmp.nodeClosureRetentionPercent)},${cmp.wholeNewEdges},${cmp.partitionTotalNewEdges},${cmp.edgeClosureLoss},${"%.4f".format(cmp.edgeClosureRetentionPercent)},${cmp.wholeClosureComputed},${cmp.partitionClosureComputed}\n"

      val path = Paths.get(csvFile)
      val existsAlready = Files.exists(path)

      if (!existsAlready) {
        Files.write(
          path,
          (header + row).getBytes("UTF-8"),
          StandardOpenOption.CREATE,
          StandardOpenOption.WRITE
        )
      } else {
        Files.write(
          path,
          row.getBytes("UTF-8"),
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
         |  "timestamp": "${metrics.timestamp}"
         |}
         |""".stripMargin

    Files.write(
      Paths.get(outputFile),
      json.getBytes("UTF-8"),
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
      (header + row).getBytes("UTF-8"),
      StandardOpenOption.CREATE,
      StandardOpenOption.TRUNCATE_EXISTING,
      StandardOpenOption.WRITE
    )
  }


  def parseRunMetricsJson(jsonPath: String): RunMetrics = {
    val text = scala.io.Source.fromFile(jsonPath).mkString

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

      if (files.isEmpty) None
      else Some(files.max)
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
      Files.write(path, (header + row).getBytes("UTF-8"),
        StandardOpenOption.CREATE, StandardOpenOption.WRITE)
    } else {
      Files.write(path, row.getBytes("UTF-8"),
        StandardOpenOption.APPEND)
    }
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
      json.getBytes("UTF-8"),
      StandardOpenOption.CREATE,
      StandardOpenOption.TRUNCATE_EXISTING,
      StandardOpenOption.WRITE
    )
  }
}