package shinerModule

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import java.nio.charset.StandardCharsets
import java.io.{File, BufferedWriter, OutputStreamWriter, PrintWriter}
import java.util.concurrent.TimeUnit



object ShinerRunner {

      private val objPat   = """\{[^{}]*\}""".r
      private val lblPat   = """"label"\s*:\s*"([^"]+)"""".r
      private val edgeKeys = Seq("\"src\"", "\"dst\"")

      private val engineLogLinePat = """^\d{2}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} (INFO|WARN|ERROR)\b""".r

      
      private val reasoningStartPat = """g-core=>:\s*Run ER components""".r
      private val reasoningEndPat   = """g-core=>:\s*Log (?:activated|deactivated)""".r
      case class EdgeRestr(connLabel: String, srcLabel: String, dstLabel: String)

      private case class GgdInfo(
            line:  String,
            index: Int,
            hops:  Int
      )


      def extractLabelsAndRestrictionsFromConstraints(
            constraintsJsonl: String

      ): (Set[String], Set[String], Set[EdgeRestr]) = {
            val varPat = """"(?:var|variable)"\s*:\s*"([^"]+)"""".r
            val srcPat = """"(?:src|fromVariable)"\s*:\s*"([^"]+)"""".r
            val dstPat = """"(?:dst|toVariable)"\s*:\s*"([^"]+)"""".r

            var nodeLabels   = Set.empty[String]
            var edgeLabels   = Set.empty[String]
            var restrictions = Set.empty[EdgeRestr]

            val source = scala.io.Source.fromFile(constraintsJsonl)


            try {
                  source.getLines().filter(_.trim.nonEmpty).foreach { line =>
                        val allObjs = objPat.findAllIn(line).toList
                        val varToLabel = collection.mutable.Map.empty[String, String]

                        allObjs.foreach { obj =>
                        if (!edgeKeys.exists(obj.contains))
                              for {
                                    v <- varPat.findFirstMatchIn(obj).map(_.group(1))
                                    l <- lblPat.findFirstMatchIn(obj).map(_.group(1))
                              } varToLabel(v) = l
                        }

                        allObjs.foreach { obj =>
                              lblPat.findFirstMatchIn(obj).foreach { m =>
                              val label = m.group(1)
                              
                              if (edgeKeys.exists(obj.contains)) {
                                    edgeLabels += label
                                    for {
                                          sv <- srcPat.findFirstMatchIn(obj).map(_.group(1))
                                          dv <- dstPat.findFirstMatchIn(obj).map(_.group(1))
                                          sl <- varToLabel.get(sv)
                                          dl <- varToLabel.get(dv)
                                    } restrictions += EdgeRestr(label, sl, dl)
                              } else nodeLabels += label
                              }
                        }
                  }
            } finally source.close()
            (nodeLabels, edgeLabels, restrictions)
            }

      private def lhsVarsOf(line: String): Set[String] = {
            val rhsIdx = line.indexOf("\"rhs\"")
            val lhsPart = if (rhsIdx < 0) line else line.substring(0, rhsIdx)
            val varPatLocal = """"(?:var|variable)"\s*:\s*"([^"]+)"""".r
            varPatLocal.findAllMatchIn(lhsPart).map(_.group(1)).toSet
      }

      private def decorateNewRhsLabels(line: String, suffix: String): String = {
            val rhsIdx = line.indexOf("\"rhs\"")
            if (rhsIdx < 0) line
            else {
                  val lhsVars = lhsVarsOf(line)
                  val varPatLocal = """"(?:var|variable)"\s*:\s*"([^"]+)"""".r
                  val lhsPart = line.substring(0, rhsIdx)
                  val rhsPart = line.substring(rhsIdx)
                  val decoratedRhsPart = objPat.replaceAllIn(rhsPart, m => {
                        val obj = m.matched
                        val res = for {
                              v <- varPatLocal.findFirstMatchIn(obj).map(_.group(1))
                              if !lhsVars.contains(v)
                              l <- lblPat.findFirstMatchIn(obj).map(_.group(1))
                        } yield obj.replace(s""""label":"$l"""", s""""label":"$l$suffix"""")
                        scala.util.matching.Regex.quoteReplacement(res.getOrElse(obj))
                  })
                  lhsPart + decoratedRhsPart
            }
      }

      private def decoratedRhsAdditions(line: String, suffix: String): (Set[String], Set[String], Set[EdgeRestr]) = {
            val rhsIdx = line.indexOf("\"rhs\"")
            if (rhsIdx < 0) (Set.empty, Set.empty, Set.empty)
            else {
                  val varPatLocal = """"(?:var|variable)"\s*:\s*"([^"]+)"""".r
                  val srcPatLocal = """"(?:src|fromVariable)"\s*:\s*"([^"]+)"""".r
                  val dstPatLocal = """"(?:dst|toVariable)"\s*:\s*"([^"]+)"""".r
                  val lhsVars = lhsVarsOf(line)
                  val rhsPart = line.substring(rhsIdx)

                  val varToLabel = collection.mutable.Map.empty[String, String]
                  objPat.findAllIn(line).foreach { obj =>
                        if (!edgeKeys.exists(obj.contains))
                              for {
                                    v <- varPatLocal.findFirstMatchIn(obj).map(_.group(1))
                                    l <- lblPat.findFirstMatchIn(obj).map(_.group(1))
                              } varToLabel(v) = l
                  }
                  def labelFor(v: String): Option[String] =
                        varToLabel.get(v).map(l => if (lhsVars.contains(v)) l else s"$l$suffix")

                  var nodeLabels   = Set.empty[String]
                  var edgeLabels   = Set.empty[String]
                  var restrictions = Set.empty[EdgeRestr]

                  objPat.findAllIn(rhsPart).foreach { obj =>
                        for {
                              v <- varPatLocal.findFirstMatchIn(obj).map(_.group(1))
                              if !lhsVars.contains(v)
                              l <- lblPat.findFirstMatchIn(obj).map(_.group(1))
                        } {
                              if (edgeKeys.exists(obj.contains)) {
                                    val decorated = s"$l$suffix"
                                    edgeLabels += decorated
                                    for {
                                          sv <- srcPatLocal.findFirstMatchIn(obj).map(_.group(1))
                                          dv <- dstPatLocal.findFirstMatchIn(obj).map(_.group(1))
                                          sl <- labelFor(sv)
                                          dl <- labelFor(dv)
                                    } restrictions += EdgeRestr(decorated, sl, dl)
                              } else {
                                    nodeLabels += s"$l$suffix"
                              }
                        }
                  }
                  (nodeLabels, edgeLabels, restrictions)
            }
      }

      private case class AnchorRequirement(edgeLabel: String, anchorIsSrc: Boolean)
      private case class LhsEdgeBinding(edgeLabel: String, anchorIsSrc: Boolean)

      private def sharedAnchorVars(line: String): Set[String] = {
            val rhsIdx = line.indexOf("\"rhs\"")
            if (rhsIdx < 0) Set.empty
            else {
                  val lhsVars = lhsVarsOf(line)
                  val varPatLocal = """"(?:var|variable)"\s*:\s*"([^"]+)"""".r
                  val rhsVars = varPatLocal.findAllMatchIn(line.substring(rhsIdx)).map(_.group(1)).toSet
                  lhsVars intersect rhsVars
            }
      }

      private def lhsEdgeBindingFor(line: String, anchorVar: String): Option[LhsEdgeBinding] = {
            val rhsIdx = line.indexOf("\"rhs\"")
            val lhsPart = if (rhsIdx < 0) line else line.substring(0, rhsIdx)
            val srcPatLocal = """"(?:src|fromVariable)"\s*:\s*"([^"]+)"""".r
            val dstPatLocal = """"(?:dst|toVariable)"\s*:\s*"([^"]+)"""".r
            objPat.findAllIn(lhsPart).flatMap { obj =>
                  if (edgeKeys.exists(obj.contains)) {
                        for {
                              l  <- lblPat.findFirstMatchIn(obj).map(_.group(1))
                              sv <- srcPatLocal.findFirstMatchIn(obj).map(_.group(1))
                              dv <- dstPatLocal.findFirstMatchIn(obj).map(_.group(1))
                              if sv == anchorVar || dv == anchorVar
                        } yield LhsEdgeBinding(l, sv == anchorVar)
                  } else None
            }.toList.headOption
      }

      private def anchorRequirements(line: String, anchorVar: String): Seq[AnchorRequirement] = {
            val rhsIdx = line.indexOf("\"rhs\"")
            if (rhsIdx < 0) Seq.empty
            else {
                  val lhsVars = lhsVarsOf(line)
                  val srcPatLocal = """"(?:src|fromVariable)"\s*:\s*"([^"]+)"""".r
                  val dstPatLocal = """"(?:dst|toVariable)"\s*:\s*"([^"]+)"""".r
                  val rhsPart = line.substring(rhsIdx)
                  objPat.findAllIn(rhsPart).flatMap { obj =>
                        if (edgeKeys.exists(obj.contains)) {
                              for {
                                    l  <- lblPat.findFirstMatchIn(obj).map(_.group(1))
                                    sv <- srcPatLocal.findFirstMatchIn(obj).map(_.group(1))
                                    dv <- dstPatLocal.findFirstMatchIn(obj).map(_.group(1))
                                    if (sv == anchorVar && !lhsVars.contains(dv)) || (dv == anchorVar && !lhsVars.contains(sv))
                              } yield AnchorRequirement(l, sv == anchorVar)
                        } else None
                  }.toSeq
            }
      }

      private def countHops(line: String): Int = objPat.findAllIn(line).filter(obj => edgeKeys.exists(obj.contains)).toSet.size

      private def splitIntoBatches(
            subNodes: DataFrame, 
            subEdges: DataFrame, 
            numBatches: Int

      ): Seq[(DataFrame, DataFrame)] = {
            if (numBatches <= 1) 
                  return Seq((subNodes, subEdges))

            val nodesWithBatch = subNodes
                  .withColumn("_batchId", pmod(hash(col("id")), lit(numBatches)))
                  .cache()

            val fromBatch = nodesWithBatch.select(col("id").as("fromId"), col("_batchId").as("_fBatch"))
            val toBatch   = nodesWithBatch.select(col("id").as("toId"),   col("_batchId").as("_tBatch"))

            val edgesWithBatches = subEdges
                  .join(fromBatch, Seq("fromId"), "inner")
                  .join(toBatch,   Seq("toId"),   "inner")

            val assignedEdges = edgesWithBatches
                  .withColumn("_batchId", explode(array_distinct(array(col("_fBatch"), col("_tBatch")))))
                  .drop("_fBatch", "_tBatch")
                  .cache()

            (0 until numBatches).map { bId =>
                  val batchEdges = assignedEdges.filter(col("_batchId") === lit(bId)).drop("_batchId")
                  val touchedIds = batchEdges.select(col("fromId").as("id"))
                        .union(batchEdges.select(col("toId").as("id")))
                        .distinct()

                  val batchNodes = nodesWithBatch.join(touchedIds, Seq("id"), "left_semi").drop("_batchId")

                  (batchNodes, batchEdges)
            }
      }


      final case class Config(
            mode: String              = "",
            partition: Int            = -1,
            nodesFinalParquet: String,
            relsFinalParquet: String,
            outDir: String,
            shinerHome: String,
            shinerJarName: String,
            constraintsJsonl: String,
            nodeIdCol: String         = "id",
            nodePartCol: String       = "partition",
            nodeLabelCol: Option[String]  = Some("label"),
            nodePropsCol: Option[String]  = Some("properties"),
            srcIdCol: String          = "src",
            dstIdCol: String          = "dst",
            relTypeCol: Option[String]    = Some("label"),
            relPropsCol: Option[String]   = Some("properties"),
            edgeTypesToReverse: Set[String] = Set("HAS_CREATOR"),
            ggdBatchSize: Int         = 50,
            maxTimeoutMs: Long        = 86400000L,
            subgraphThreshold: Long   = 1000000L,
            subprocessHeapGb: Int     = 175,
            coresPerPartition: Int    = 0,
            maxClosureRounds: Int     = 10
      )

      def writeLocalFile(path: String, content: String): Unit = {

            val writer = new PrintWriter(new File(path))
            try { writer.write(content) } 
            finally { writer.close() }
      }

      def writeJsonArrayStreaming(df: DataFrame, outFile: String, fs: FileSystem): Unit = {
            val outPath = new HadoopPath(outFile)

            if (fs.exists(outPath)) fs.delete(outPath, true)
                  val os = fs.create(outPath, true)

            try {
                  val it = df.toJSON.toLocalIterator()
                  while (it.hasNext) {
                        os.write(it.next().getBytes(StandardCharsets.UTF_8))
                        os.write("\n".getBytes(StandardCharsets.UTF_8))
                  }
            } finally { os.close() }
      }

      private def writeEmptyJsonArray(outFile: String, fs: FileSystem): Unit = {
            val outPath = new HadoopPath(outFile)

            if (fs.exists(outPath)) fs.delete(outPath, false)
                  val os = fs.create(outPath, true)

            try { }
            finally { os.close() }
      }

      case class RunResult(
            exitCode: Int,
            hopSummaries: Seq[ReasoningMetrics.HopSummary],
            startupOverheadSeconds: Double = 0.0,
            pureReasoningSeconds: Double = 0.0,
            firstReasoningStartNs: Long = -1L,
            lastReasoningEndNs: Long = -1L,
            closureRoundsRun: Int = 1,
            closureConverged: Boolean = true
      )

      private case class SubprocessResult(
            exitCode: Int,
            startupOverheadSeconds: Double,
            reasoningDurationsSeconds: Seq[Double] = Seq.empty,
            firstReasoningStartNs: Long = -1L,
            lastReasoningEndNs: Long = -1L
      )

      def run(spark: SparkSession, cfg: Config): RunResult = {

            implicit val s: SparkSession = spark
            import spark.implicits._
            val fs = FileSystem.get(spark.sparkContext.hadoopConfiguration)

            val isWholeDataset  = cfg.mode.toLowerCase == "whole_dataset"
            val subDirName      = if (isWholeDataset) "whole_graph" else s"part=${cfg.partition}"
            val baseDir         = s"${cfg.outDir}/$subDirName"
            val graphRootDir    = s"$baseDir/graphs"
            val ggdFolder       = s"$baseDir/ggds"
            val finalOutputPath = s"$baseDir/shiner_output"
            val logDir          = s"$baseDir/logs"

            Seq(graphRootDir, ggdFolder, finalOutputPath, logDir)
                  .foreach(p => fs.mkdirs(new HadoopPath(p)))


            val outputJsonLink = java.nio.file.Paths.get(s"$baseDir/output_json")
            if (!java.nio.file.Files.exists(outputJsonLink)) {
                        java.nio.file.Files.createSymbolicLink(outputJsonLink,java.nio.file.Paths.get(finalOutputPath))
            }

            val (nodesFiltered, relsFiltered) = 
                  if (isWholeDataset) {
                        println(s"--- MODE: WHOLE DATASET ---")
                        (spark.read.format("parquet").load(cfg.nodesFinalParquet), spark.read.format("parquet").load(cfg.relsFinalParquet))
                  
                  } else {
                        println(s"--- MODE: PER PARTITION (${cfg.partition}) ---")
                        (spark.read.format("parquet").load(cfg.nodesFinalParquet).filter(col(cfg.nodePartCol) === lit(cfg.partition)),
                        spark.read.format("parquet").load(cfg.relsFinalParquet).filter(col(cfg.nodePartCol) === lit(cfg.partition)))
                  }

            println(s"Input: ${nodesFiltered.count()} nodes, ${relsFiltered.count()} edges")




            val allNodeLabels      = nodesFiltered.select(col("label")).distinct().as[String].collect().toList
            val allEdgeLabels      = relsFiltered.select(col("label")).distinct().as[String].collect().toList
            val availableEdgeTypes = allEdgeLabels.toSet
            val availableNodeTypes = allNodeLabels.toSet

            val (ggdNodeLabels, ggdEdgeLabels, ggdRestrictions) = extractLabelsAndRestrictionsFromConstraints(cfg.constraintsJsonl)

            val effectiveNodeLabels = (allNodeLabels.toSet ++ ggdNodeLabels).toList
            val effectiveEdgeLabels = (allEdgeLabels.toSet ++ ggdEdgeLabels).toList
            val newNodeLabels       = ggdNodeLabels -- allNodeLabels.toSet
            val newEdgeLabels       = ggdEdgeLabels -- allEdgeLabels.toSet

            val propSchema = MapType(StringType, StringType)

            val nShiner = nodesFiltered.select(
                  col("id"),
                  col("label"),
                  from_json(col("properties"), propSchema).as("properties")

            ).cache()

      val edgesToReverse = cfg.edgeTypesToReverse
      val eShiner = relsFiltered.select(
            col("id"),
            when(col("label").isin(edgesToReverse.toSeq: _*), col("toId")).otherwise(col("fromId")).as("fromId"),
            when(col("label").isin(edgesToReverse.toSeq: _*), col("fromId")).otherwise(col("toId")).as("toId"),
            col("label"),
            from_json(col("properties"), propSchema).as("properties")
      ).cache()

      import scala.collection.JavaConverters._

      val allEdgeRestrictionsJson: List[String] = eShiner.as("r")
      .join(nShiner.as("s"), col("r.fromId") === col("s.id"))
      .join(nShiner.as("d"), col("r.toId")   === col("d.id"))
      .select(col("r.label"), col("s.label").as("srcLabel"), col("d.label").as("dstLabel"))
      .distinct()
      .toLocalIterator().asScala

      .map(row => s"""{"connLabel":"${row.getString(0)}","sourceLabel":"${row.getString(1)}","destinationLabel":"${row.getString(2)}"}"""
      ).toList


      val allRules = scala.io.Source.fromFile(cfg.constraintsJsonl)
            .getLines().filter(_.trim.nonEmpty).toList

      def lhsPart(line: String): String = {
            val idx = line.indexOf("\"rhs\"")
            if (idx > 0) 
                  line.substring(0, idx) 
            else 
                  line
      }


      def lhsEdgeLabelsOf(line: String): Set[String] = objPat.findAllIn(lhsPart(line)).toList
            .filter(obj => edgeKeys.exists(obj.contains))
            .flatMap(obj => lblPat.findFirstMatchIn(obj).map(_.group(1))).toSet


      def lhsNodeLabelsOf(line: String): Set[String] = objPat.findAllIn(lhsPart(line)).toList
            .filter(obj => !edgeKeys.exists(obj.contains))
            .flatMap(obj => lblPat.findFirstMatchIn(obj).map(_.group(1))).toSet

      def lhsTypeRestrictionsOf(line: String): Set[EdgeRestr] = {
            val varPat = """"(?:var|variable)"\s*:\s*"([^"]+)"""".r
            val srcPat = """"(?:src|fromVariable)"\s*:\s*"([^"]+)"""".r
            val dstPat = """"(?:dst|toVariable)"\s*:\s*"([^"]+)"""".r
            val part = lhsPart(line)
            val allObjs = objPat.findAllIn(part).toList
            val varToLabel = collection.mutable.Map.empty[String, String]
            allObjs.foreach { obj =>
                  if (!edgeKeys.exists(obj.contains))
                        for {
                              v <- varPat.findFirstMatchIn(obj).map(_.group(1))
                              l <- lblPat.findFirstMatchIn(obj).map(_.group(1))
                        } varToLabel(v) = l
            }
            allObjs.flatMap { obj =>
                  lblPat.findFirstMatchIn(obj).flatMap { m =>
                        val label = m.group(1)
                        if (edgeKeys.exists(obj.contains)) {
                              for {
                                    sv <- srcPat.findFirstMatchIn(obj).map(_.group(1))
                                    dv <- dstPat.findFirstMatchIn(obj).map(_.group(1))
                                    sl <- varToLabel.get(sv)
                                    dl <- varToLabel.get(dv)
                              } yield EdgeRestr(label, sl, dl)
                        } else None
                  }
            }.toSet
      }

      def restrictEdgesByType(edges: DataFrame, nodes: DataFrame, pairs: Set[(String, String)]): DataFrame = {
            val nodeLabelDf = nodes.select(col("id").as("__nid"), col("label").as("__nlabel"))
            val withFromLabel = edges.join(
                  nodeLabelDf.withColumnRenamed("__nid", "fromId").withColumnRenamed("__nlabel", "fromLabel"),
                  Seq("fromId"), "left")
            val withBothLabels = withFromLabel.join(
                  nodeLabelDf.withColumnRenamed("__nid", "toId").withColumnRenamed("__nlabel", "toLabel"),
                  Seq("toId"), "left")
            val condition = pairs.map { case (sl, dl) =>
                  col("fromLabel") === lit(sl) && col("toLabel") === lit(dl)
            }.reduce(_ || _)
            withBothLabels.filter(condition).drop("fromLabel", "toLabel")
      }


      val applicableRules: List[String] = if (availableEdgeTypes.isEmpty) {
            println(s"[INFO] No edges in $subDirName — skipping all ${allRules.size} GGDs")
            List.empty

      } else {allRules.filter { line =>
                  val lhsEdges = lhsEdgeLabelsOf(line)
                  val lhsNodes = lhsNodeLabelsOf(line)
                  (lhsEdges.isEmpty || lhsEdges.exists(availableEdgeTypes.contains)) &&
                  (lhsNodes.isEmpty || lhsNodes.forall(availableNodeTypes.contains))
                  
            }
      }
      println(s"[INFO] Applicable GGDs: ${applicableRules.size} / ${allRules.size}")



      def writeOriginalToOutput(): Unit = {(effectiveNodeLabels ++ effectiveEdgeLabels).distinct.foreach { l =>
                  val outDir = s"$finalOutputPath/$l"
                  fs.mkdirs(new HadoopPath(outDir))

                  if (effectiveEdgeLabels.contains(l))
                        writeJsonArrayStreaming(eShiner.filter(col("label") === lit(l))
                        .select("fromId","id","label","toId","properties"), s"$outDir/data.json", fs)
                  else
                        writeJsonArrayStreaming(nShiner.filter(col("label") === lit(l))
                        .select("id","label","properties"), s"$outDir/data.json", fs)
            }
      }

      if (applicableRules.isEmpty) {
            println(s"[INFO] No applicable GGDs — writing original data, skipping sHINER")
            writeOriginalToOutput()
            nShiner.unpersist(); eShiner.unpersist()
            
            return RunResult(exitCode = 0, hopSummaries = Seq.empty, closureRoundsRun = 0, closureConverged = true)
      }

      def transformGgd(line: String, name: String, graphName: String): String = line
            .replace("\"lhs\"", "\"sourceGP\"").replace("\"rhs\"", "\"targetGP\"")
            .replace("\"nodes\"", "\"vertices\"").replace("\"var\"", "\"variable\"")
            .replace("\"src\"", "\"fromVariable\"").replace("\"dst\"", "\"toVariable\"")
            .replace("\"sourceGP\":{", s"""\"sourceGP\":[{\"name\":\"$graphName\",""")
            .replace("},\"targetGP\":{", s"""}],\"sourceCons\":[],\"targetGP\":[{\"name\":\"$graphName\",""")
            .replace("}}", "}],\"targetCons\":[]}")

      val infeasibleLog  = new PrintWriter(new File(s"$baseDir/infeasible_ggds.log"))
      var aggregatedExit = 0
      var totalStartupOverheadSeconds = 0.0
      var totalPureReasoningSeconds = 0.0
      var overallFirstReasoningStartNs = -1L
      var overallLastReasoningEndNs = -1L

      val ggdRuntimes  = scala.collection.mutable.Map.empty[Int, Double]
      val ggdTimedOuts = scala.collection.mutable.Set.empty[Int]

      case class WorkItem(info: GgdInfo, batchIdx: Int, graphName: String, ggdId: String, bGgdDir: String, bOutPath: String)

      val allSeenGgds = scala.collection.mutable.Map.empty[String, GgdInfo]

      var curNShiner = nShiner
      var curEShiner = eShiner
      var round = 0
      var converged = false
      var stop = false
      val emptyMap = typedLit(Map.empty[String, String])

      while (!stop) {
      round += 1

      val curAvailableEdgeTypes = curEShiner.select(col("label")).distinct().as[String].collect().toSet
      val curAvailableNodeTypes = curNShiner.select(col("label")).distinct().as[String].collect().toSet

      val applicableRules: List[String] = if (curAvailableEdgeTypes.isEmpty) {
            List.empty
      } else {
            allRules.filter { line =>
                  val lhsEdges = lhsEdgeLabelsOf(line)
                  val lhsNodes = lhsNodeLabelsOf(line)
                  (lhsEdges.isEmpty || lhsEdges.exists(curAvailableEdgeTypes.contains)) &&
                  (lhsNodes.isEmpty || lhsNodes.forall(curAvailableNodeTypes.contains))
            }
      }
      println(s"[INFO] Round $round for $subDirName: Applicable GGDs: ${applicableRules.size} / ${allRules.size}")

      val classifiedGgds: Seq[GgdInfo] = applicableRules.zipWithIndex.map { case (line, idx) => GgdInfo(line, idx, countHops(line)) }
      val sortedGgds = classifiedGgds.sortBy(_.hops)
      sortedGgds.foreach(g => allSeenGgds(g.line) = g)

      val lhsTypePairsByLabel: Map[String, Set[(String, String)]] =
            sortedGgds.flatMap(g => lhsTypeRestrictionsOf(g.line))
                  .groupBy(_.connLabel)
                  .map { case (lbl, rs) => lbl -> rs.map(r => (r.srcLabel, r.dstLabel)).toSet }

      val rhsAdditionsByGgd: Seq[(GgdInfo, Set[String], Set[String], Set[EdgeRestr])] =
            sortedGgds.map { info =>
                  val (n, e, r) = decoratedRhsAdditions(info.line, s"__ggd${info.index}")
                  (info, n, e, r)
            }
      val decoratedNodeLabels = rhsAdditionsByGgd.flatMap(_._2).toSet
      val decoratedEdgeLabels = rhsAdditionsByGgd.flatMap(_._3).toSet
      val decoratedRestrictions = rhsAdditionsByGgd.flatMap(_._4).toSet

      val nodeLabelsEmpty = newNodeLabels -- curAvailableNodeTypes
      val edgeLabelsEmpty = newEdgeLabels -- curAvailableEdgeTypes

      val fullRestrictionsJson = (
            allEdgeRestrictionsJson ++
            ggdRestrictions
                  .map(r => s"""{"connLabel":"${r.connLabel}","sourceLabel":"${r.srcLabel}","destinationLabel":"${r.dstLabel}"}""") ++
            decoratedRestrictions
                  .map(r => s"""{"connLabel":"${r.connLabel}","sourceLabel":"${r.srcLabel}","destinationLabel":"${r.dstLabel}"}""")
      ).mkString(", ")

      val vJsonFull = (effectiveNodeLabels ++ decoratedNodeLabels).map(l => s""""$l"""").mkString(", ")
      val eJsonFull = (effectiveEdgeLabels ++ decoratedEdgeLabels).map(l => s""""$l"""").mkString(", ")

      val ggdOutputs = scala.collection.mutable.ListBuffer.empty[(String, String, Int)]

      val totalNodeCount = curNShiner.count()
      val totalEdgeCount = curEShiner.count()
      println(s"[INFO] Round $round for $subDirName: $totalNodeCount nodes, $totalEdgeCount edges")

      val numBatches =
            if (totalEdgeCount > cfg.subgraphThreshold)
                  math.min(math.ceil(totalEdgeCount.toDouble / cfg.subgraphThreshold).toInt, 8)
            else 1

      if (numBatches > 1)
            println(s"[INFO] Round $round for $subDirName: exceeds threshold — splitting into $numBatches batches (threshold=${cfg.subgraphThreshold})")

      val batchGraphs: Seq[(Int, String, String)] =
            splitIntoBatches(curNShiner, curEShiner, numBatches).zipWithIndex.map { case ((bNodes, bEdges), batchIdx) =>

                  val graphId   = if (numBatches == 1)
                        s"r${round}_full_graph"
                  else
                        s"r${round}_full_graph_b$batchIdx"

                  val graphName = graphId
                  val gPath     = new File(s"$graphRootDir/$graphId").getAbsolutePath
                  new java.io.File(gPath).mkdirs()


                  effectiveNodeLabels.foreach { l =>
                  val lp = s"$gPath/$l"; new java.io.File(lp).mkdirs()

                  if (nodeLabelsEmpty.contains(l))
                        writeEmptyJsonArray(s"$lp/data.json", fs)
                  else
                        writeJsonArrayStreaming(bNodes.filter(col("label") === lit(l)), s"$lp/data.json", fs)
                  }


                  effectiveEdgeLabels.foreach { l => val lp = s"$gPath/$l"; new java.io.File(lp).mkdirs()

                  if (edgeLabelsEmpty.contains(l))
                        writeEmptyJsonArray(s"$lp/data.json", fs)
                  else {
                        val labelEdges = bEdges.filter(col("label") === lit(l))
                        val scopedEdges = lhsTypePairsByLabel.get(l) match {
                              case Some(pairs) if pairs.nonEmpty => restrictEdgesByType(labelEdges, bNodes, pairs)
                              case _ => labelEdges
                        }
                        writeJsonArrayStreaming(scopedEdges, s"$lp/data.json", fs)
                  }
                  }

                  (decoratedNodeLabels ++ decoratedEdgeLabels).foreach { l =>
                        val lp = s"$gPath/$l"; new java.io.File(lp).mkdirs()
                        writeEmptyJsonArray(s"$lp/data.json", fs)
                  }

                  writeLocalFile(s"$gPath/config.json", s"""{"graphName":"$graphName","graphRootDir":"$gPath","vertexLabels":[$vJsonFull],"edgeLabels":[$eJsonFull],"pathLabels":[],"edgeRestrictions":[$fullRestrictionsJson],"pathRestrictions":[]}""")
                  (batchIdx, gPath, graphName)
            }

            val lhsEdgeLabelsNeeded: Set[String] =
                  sortedGgds.flatMap(g => sharedAnchorVars(g.line).flatMap(v => lhsEdgeBindingFor(g.line, v).map(_.edgeLabel))).toSet
            val pristineLhsEdgePaths: Map[(String, Int), String] =
                  (for {
                        label <- lhsEdgeLabelsNeeded
                        (batchIdx, gPath, _) <- batchGraphs
                  } yield {
                        val pristineDir = s"$gPath/${label}__pristine"
                        new java.io.File(pristineDir).mkdirs()
                        java.nio.file.Files.copy(
                              java.nio.file.Paths.get(s"$gPath/$label/data.json"),
                              java.nio.file.Paths.get(s"$pristineDir/data.json"),
                              java.nio.file.StandardCopyOption.REPLACE_EXISTING
                        )
                        (label, batchIdx) -> s"$pristineDir/data.json"
                  }).toMap

            sortedGgds.foreach { info =>
            println(s"\n[Round $round][GGD ${info.index}] ${info.hops}-hop | timeout=${cfg.maxTimeoutMs / 1000}s")

            val workItems      = scala.collection.mutable.ArrayBuffer.empty[WorkItem]
            val combinedScript = new StringBuilder()

            sharedAnchorVars(info.line).foreach { anchorVar =>
                  for {
                        binding <- lhsEdgeBindingFor(info.line, anchorVar)
                        reqs = anchorRequirements(info.line, anchorVar)
                        if reqs.nonEmpty
                  } {
                        val alreadySatisfiedIds = reqs.map { req =>
                              curEShiner.filter(col("label") === lit(req.edgeLabel))
                                    .select((if (req.anchorIsSrc) col("fromId") else col("toId")).as("id"))
                                    .distinct()
                        }.reduce((a, b) => a.join(b, Seq("id"), "inner"))

                        batchGraphs.foreach { case (batchIdx, gPath, _) =>
                              pristineLhsEdgePaths.get((binding.edgeLabel, batchIdx)).foreach { pristinePath =>
                                    val pristine = spark.read.json(pristinePath)
                                    if (pristine.columns.isEmpty) {
                                          writeEmptyJsonArray(s"$gPath/${binding.edgeLabel}/data.json", fs)
                                    } else {
                                          val anchorCol = if (binding.anchorIsSrc) "fromId" else "toId"
                                          val stillNeeded = pristine.join(alreadySatisfiedIds, pristine(anchorCol) === alreadySatisfiedIds("id"), "left_anti")
                                          writeJsonArrayStreaming(stillNeeded, s"$gPath/${binding.edgeLabel}/data.json", fs)
                                    }
                              }
                        }
                  }
            }

            batchGraphs.foreach { case (batchIdx, gPath, graphName) =>

                  val ggdId   = if (numBatches == 1) s"r${round}_ggd_${info.index}" else s"r${round}_ggd_${info.index}_b$batchIdx"
                  val bGgdDir = new File(s"$ggdFolder/$ggdId").getAbsolutePath
                  val bOutPath = s"$finalOutputPath/$ggdId"

                  new java.io.File(bGgdDir).mkdirs()

                  val (thisNodeAdds, thisEdgeAdds, thisRestrAdds) = decoratedRhsAdditions(info.line, s"__ggd${info.index}")
                  val vJsonThis = (effectiveNodeLabels ++ thisNodeAdds).map(l => s""""$l"""").mkString(", ")
                  val eJsonThis = (effectiveEdgeLabels ++ thisEdgeAdds).map(l => s""""$l"""").mkString(", ")
                  val restrJsonThis = (
                        allEdgeRestrictionsJson ++
                        ggdRestrictions.map(r => s"""{"connLabel":"${r.connLabel}","sourceLabel":"${r.srcLabel}","destinationLabel":"${r.dstLabel}"}""") ++
                        thisRestrAdds.map(r => s"""{"connLabel":"${r.connLabel}","sourceLabel":"${r.srcLabel}","destinationLabel":"${r.dstLabel}"}""")
                  ).mkString(", ")
                  writeLocalFile(s"$gPath/config.json", s"""{"graphName":"$graphName","graphRootDir":"$gPath","vertexLabels":[$vJsonThis],"edgeLabels":[$eJsonThis],"pathLabels":[],"edgeRestrictions":[$restrJsonThis],"pathRestrictions":[]}""")
                  thisNodeAdds.foreach { l => val lp = s"$gPath/$l"; new java.io.File(lp).mkdirs(); if (!new File(s"$lp/data.json").exists()) writeEmptyJsonArray(s"$lp/data.json", fs) }
                  thisEdgeAdds.foreach { l => val lp = s"$gPath/$l"; new java.io.File(lp).mkdirs(); if (!new File(s"$lp/data.json").exists()) writeEmptyJsonArray(s"$lp/data.json", fs) }

                  val ggdName = s"ggd_${info.index}"
                  val decoratedLine = decorateNewRhsLabels(info.line, s"__ggd${info.index}")
                  writeLocalFile(s"$bGgdDir/$ggdName.json", transformGgd(decoratedLine, ggdName, graphName))
                  writeLocalFile(s"$bGgdDir/config.json", s"""{"path":"$bGgdDir/","names":["$ggdName"]}""")

                  val batchTag = if (numBatches == 1) "" else s" batch $batchIdx/${numBatches - 1}"
                  println(s"  Queuing sHINer$batchTag...")

                  combinedScript.append(s"\\j $gPath\n\\g $bGgdDir/config.json\n\\e\n\\v\n\\c $graphName,$bOutPath\n")
                  workItems += WorkItem(info, batchIdx, graphName, ggdId, bGgdDir, bOutPath)
            }
            combinedScript.append("\\q\n")

            val runCfgName = s"runconfig_r${round}_ggd${info.index}.json"
            val runCfg     = s"$baseDir/$runCfgName"
            val ggdLog     = s"$logDir/shiner_r${round}_ggd${info.index}.log"
            val bootstrapGgdDir = workItems.headOption.map(_.bGgdDir).getOrElse(ggdFolder)

            writeLocalFile(runCfg, s"""{"query":"spark","database":"$baseDir/","ggds":"$bootstrapGgdDir/config.json","rawoath":"none","rawurl":"none","rawsave":"none","rawpath":"none","jdbcurl":"none","username":"none","pwd":"none"}""")
            println(s"\nRunning sHINer for round $round GGD ${info.index} (${workItems.size} batch job(s), timeout=${cfg.maxTimeoutMs / 1000}s)...")

            val runStart  = System.nanoTime()
            val subResult = runJarWithScriptTimeoutWithRetry(
                  cfg.shinerHome, cfg.shinerJarName, baseDir,
                  runCfgName, combinedScript.toString, ggdLog,
                  cfg.maxTimeoutMs, cfg.subprocessHeapGb, cfg.coresPerPartition
            )

            val runSeconds = (System.nanoTime() - runStart) / 1e9
            totalStartupOverheadSeconds += subResult.startupOverheadSeconds
            totalPureReasoningSeconds += subResult.reasoningDurationsSeconds.sum
            if (subResult.firstReasoningStartNs > 0 && (overallFirstReasoningStartNs < 0 || subResult.firstReasoningStartNs < overallFirstReasoningStartNs))
                  overallFirstReasoningStartNs = subResult.firstReasoningStartNs
            if (subResult.lastReasoningEndNs > overallLastReasoningEndNs)
                  overallLastReasoningEndNs = subResult.lastReasoningEndNs

            val cleanRunSeconds = math.max(0.0, runSeconds - subResult.startupOverheadSeconds)
            val perJobSecondsSeq: Seq[Double] =
                  if (subResult.reasoningDurationsSeconds.size == workItems.size) {
                        subResult.reasoningDurationsSeconds
                  } else {
                        val fallbackTotal =
                              if (subResult.reasoningDurationsSeconds.nonEmpty) subResult.reasoningDurationsSeconds.sum
                              else cleanRunSeconds
                        val evenShare = if (workItems.nonEmpty) fallbackTotal / workItems.size else 0.0
                        Seq.fill(workItems.size)(evenShare)
                  }

            workItems.zip(perJobSecondsSeq).foreach { case (item, perJobSeconds) =>
                  ggdRuntimes(item.info.index) = ggdRuntimes.getOrElse(item.info.index, 0.0) + perJobSeconds

                  val outputExists = fs.exists(new HadoopPath(item.bOutPath))

                  if (subResult.exitCode == -1 && !outputExists) {
                        println(s"  TIMEOUT — GGD ${item.info.index} logged as infeasible")
                        ggdTimedOuts += item.info.index
                        infeasibleLog.println(s"INFEASIBLE\tround=$round\tggdIndex=${item.info.index}\thops=${item.info.hops}\tbatch=${item.batchIdx}\ttimeoutMs=${cfg.maxTimeoutMs}")
                        infeasibleLog.flush()

                        if (aggregatedExit == 0) aggregatedExit = -1

                  } else if (subResult.exitCode != 0 && !outputExists) {
                        println(s"  WARN exit=${subResult.exitCode} for GGD ${item.info.index}")
                        if (aggregatedExit == 0) aggregatedExit = subResult.exitCode

                  } else {
                        println(s"  OK — GGD ${item.info.index}")
                        ggdOutputs += ((item.bOutPath, item.graphName, item.info.index))
                  }
            }
      }

      println(s"\n--- Round $round: Consolidation & Deduplication ---")
      val roundSnapshotDir = s"$baseDir/round_snapshots/r$round"
      val roundNodePaths = scala.collection.mutable.ArrayBuffer.empty[String]
      val roundEdgePaths = scala.collection.mutable.ArrayBuffer.empty[String]
      var roundNewCount = 0L

      (effectiveNodeLabels ++ effectiveEdgeLabels).distinct.foreach { l =>
            val labelDir      = s"$finalOutputPath/$l"
            val finalDataPath = new HadoopPath(s"$labelDir/data.json")
            fs.mkdirs(new HadoopPath(labelDir))

            val inferredDfs = ggdOutputs.flatMap { case (outPath, gName, ggdIdx) =>
            val decoratedPath = new HadoopPath(s"$outPath/$gName/${l}__ggd$ggdIdx")
            val p = if (fs.exists(decoratedPath)) decoratedPath else new HadoopPath(s"$outPath/$gName/$l")

            val requiredCols = if (effectiveEdgeLabels.contains(l)) Seq("fromId", "toId") else Seq("id")

            val rawDfOpt = if (fs.exists(p)) {
                  try {
                        Some(spark.read.json(p.toString))
                  } catch {
                        case _: org.apache.spark.sql.AnalysisException => None
                  }
            } else None

            rawDfOpt match {
                  case Some(rawDf) =>
                  if (rawDf.columns.nonEmpty && requiredCols.forall(rawDf.columns.contains)) {
                        var df = rawDf
                        if (df.columns.contains("label")) df = df.filter(col("label").isNotNull)
                        if (df.columns.contains("fromId") && df.columns.contains("toId"))
                              df = df.filter(col("fromId") =!= col("toId"))
                        Some(df)
                  } else
                        None

                  case None => None
            }

            }.toList



      val unionedOpt = if (inferredDfs.isEmpty)
          None
      else {
          val allCols = inferredDfs.flatMap(_.columns).distinct
          val normalizedDfs = inferredDfs.map { df =>
                val missingCols = allCols.diff(df.columns)
                missingCols.foldLeft(df) { (accDf, c) => accDf.withColumn(c, lit(null)) }
          }
          Some(normalizedDfs.reduce(_ unionByName _))
      }


      unionedOpt match {case Some(rawInferred)

            if !rawInferred.isEmpty =>
                  val inferredDF = rawInferred.withColumn("label", lit(l))

                  if (effectiveEdgeLabels.contains(l)) {
                        val origDF = curEShiner.filter(col("label") === lit(l))

                        val infFixed = (
                              if (inferredDF.columns.contains("id"))
                                    inferredDF.withColumn("id", col("id").cast("string"))

                              else inferredDF.withColumn("id", lit(null).cast("string")))
                                    .select(col("fromId").cast("long"), col("id"), col("label"), col("toId").cast("long"))

                        val origFixed = origDF.select(
                              col("fromId").cast("long"), col("id").cast("string").as("id"),
                              col("label"), col("toId").cast("long")
                        )

                        val deduped = infFixed.union(origFixed)
                              .dropDuplicates("fromId","toId","label")
                              .join(
                                    origDF.select(col("fromId").cast("long"), col("toId").cast("long"), col("label"), col("properties")),
                                    Seq("fromId","toId","label"), "left")
                              .withColumn("properties", coalesce(col("properties"), emptyMap))
                              .cache()

                        val dedupedCount = deduped.count()
                        writeJsonArrayStreaming(deduped, finalDataPath.toString, fs)
                        val edgePath = s"$roundSnapshotDir/edges/$l"
                        deduped.select(
                              col("fromId").cast("long"), col("id").cast("string").as("id"),
                              col("label"), col("toId").cast("long"), col("properties")
                        ).write.mode("overwrite").parquet(edgePath)
                        roundEdgePaths += edgePath
                        deduped.unpersist()
                        roundNewCount += (dedupedCount - origDF.count())


                  } else {
                        val origDF = curNShiner.filter(col("label") === lit(l))
                        val infFixed = (
                              if (inferredDF.columns.contains("id"))
                                    inferredDF.withColumn("id", col("id").cast("string"))

                              else inferredDF.withColumn("id", lit(null).cast("string")))
                                    .select(col("id"), col("label"))


                        val origFixed = origDF.select(col("id").cast("string").as("id"), col("label"))
                        val deduped = infFixed.union(origFixed)
                              .dropDuplicates("id")
                              .join(origDF.select(col("id").cast("string").as("id"), col("properties")), Seq("id"), "left")
                              .withColumn("properties", coalesce(col("properties"), emptyMap))
                              .cache()

                        val dedupedCount = deduped.count()
                        writeJsonArrayStreaming(deduped, finalDataPath.toString, fs)
                        val nodePath = s"$roundSnapshotDir/nodes/$l"
                        deduped.select(col("id").cast("string").as("id"), col("label"), col("properties"))
                              .write.mode("overwrite").parquet(nodePath)
                        roundNodePaths += nodePath
                        deduped.unpersist()
                        roundNewCount += (dedupedCount - origDF.count())
                  }

                  case _ => val origOnly =

                  if (effectiveEdgeLabels.contains(l))
                        curEShiner.filter(col("label") === lit(l)).select(
                              col("fromId").cast("long"), col("id").cast("string").as("id"),
                              col("label"), col("toId").cast("long"), col("properties")
                        )
                  else
                        curNShiner.filter(col("label") === lit(l)).select(
                              col("id").cast("string").as("id"), col("label"), col("properties")
                        )

                        writeJsonArrayStreaming(origOnly, finalDataPath.toString, fs)
                        if (effectiveEdgeLabels.contains(l)) {
                              val edgePath = s"$roundSnapshotDir/edges/$l"
                              origOnly.write.mode("overwrite").parquet(edgePath)
                              roundEdgePaths += edgePath
                        } else {
                              val nodePath = s"$roundSnapshotDir/nodes/$l"
                              origOnly.write.mode("overwrite").parquet(nodePath)
                              roundNodePaths += nodePath
                        }
                  }
      }

      val nextNShiner = spark.read.parquet(roundNodePaths: _*).cache()
      val nextEShiner = spark.read.parquet(roundEdgePaths: _*).cache()
      nextNShiner.count(); nextEShiner.count()

      println(s"[INFO] Round $round for $subDirName: $roundNewCount new node+edge record(s)")

      curNShiner.unpersist()
      curEShiner.unpersist()
      curNShiner = nextNShiner
      curEShiner = nextEShiner

      if (roundNewCount == 0L) {
            converged = true
            stop = true
      } else if (round >= cfg.maxClosureRounds) {
            println(s"[WARN] Reached maxClosureRounds=${cfg.maxClosureRounds} for $subDirName without full convergence — stopping with round $round's results.")
            stop = true
      }
      }

      infeasibleLog.close()
      val closureRoundsRun = round
      val closureConverged = converged

      curNShiner.unpersist()
      curEShiner.unpersist()
      println(s"Finished processing for $subDirName ($closureRoundsRun round(s), converged=$closureConverged)")

      val hopSummaries: Seq[ReasoningMetrics.HopSummary] = allSeenGgds.values.toSeq
            .groupBy(_.hops)
            .map { case (hop, infos) =>
                  val totalSec = infos.map(i => ggdRuntimes.getOrElse(i.index, 0.0)).sum
                  val timedOut = infos.count(i => ggdTimedOuts.contains(i.index))

                  ReasoningMetrics.HopSummary(
                        hop                = hop,
                        ggdCount           = infos.size,
                        completedCount     = infos.size - timedOut,
                        timedOutCount      = timedOut,
                        totalRuntimeSeconds = totalSec,
                        ggdIndices         = infos.map(_.index).sorted
                  )
            }
            .toSeq.sortBy(_.hop)

            RunResult(
                  exitCode = aggregatedExit,
                  hopSummaries = hopSummaries,
                  startupOverheadSeconds = totalStartupOverheadSeconds,
                  pureReasoningSeconds = totalPureReasoningSeconds,
                  firstReasoningStartNs = overallFirstReasoningStartNs,
                  lastReasoningEndNs = overallLastReasoningEndNs,
                  closureRoundsRun = closureRoundsRun,
                  closureConverged = closureConverged
            )
      }

      def runBatch(spark: SparkSession, cfgs: Seq[Config]): Map[Int, RunResult] = {
            implicit val s: SparkSession = spark
            import spark.implicits._
            val fs = FileSystem.get(spark.sparkContext.hadoopConfiguration)

            require(cfgs.nonEmpty, "runBatch requires at least one Config")

            def lhsPart(line: String): String = {
                  val idx = line.indexOf("\"rhs\"")
                  if (idx > 0) line.substring(0, idx) else line
            }
            
            def lhsEdgeLabelsOf(line: String): Set[String] = objPat.findAllIn(lhsPart(line)).toList
                  .filter(obj => edgeKeys.exists(obj.contains))
                  .flatMap(obj => lblPat.findFirstMatchIn(obj).map(_.group(1))).toSet

            def lhsNodeLabelsOf(line: String): Set[String] = objPat.findAllIn(lhsPart(line)).toList
                  .filter(obj => !edgeKeys.exists(obj.contains))
                  .flatMap(obj => lblPat.findFirstMatchIn(obj).map(_.group(1))).toSet

            def transformGgd(line: String, name: String, graphName: String): String = line
                  .replace("\"lhs\"", "\"sourceGP\"").replace("\"rhs\"", "\"targetGP\"")
                  .replace("\"nodes\"", "\"vertices\"").replace("\"var\"", "\"variable\"")
                  .replace("\"src\"", "\"fromVariable\"").replace("\"dst\"", "\"toVariable\"")
                  .replace("\"sourceGP\":{", s"""\"sourceGP\":[{\"name\":\"$graphName\",""")
                  .replace("},\"targetGP\":{", s"""}],\"sourceCons\":[],\"targetGP\":[{\"name\":\"$graphName\",""")
                  .replace("}}", "}],\"targetCons\":[]}")

            case class PartCtx(
                  cfg: Config,
                  baseDir: String,
                  ggdFolder: String,
                  finalOutputPath: String,
                  nShiner: DataFrame,
                  eShiner: DataFrame,
                  effectiveNodeLabels: List[String],
                  effectiveEdgeLabels: List[String],
                  newNodeLabels: Set[String],
                  newEdgeLabels: Set[String],
                  sortedGgds: Seq[GgdInfo],
                  batchGraphs: Seq[(Int, String, String)],
                  noGgds: Boolean,
                  ggdRestrictions: Set[EdgeRestr] = Set.empty,
                  allEdgeRestrictionsJson: List[String] = List.empty
            )

            println(s"\n[BATCH] Preparing ${cfgs.size} partition(s) (${cfgs.map(_.partition).sorted.mkString(",")}) for a single shared sHINer session...")

 
            val partCtxs: Seq[PartCtx] = cfgs.map { cfg =>
                  val subDirName      = s"part=${cfg.partition}"
                  val baseDir         = s"${cfg.outDir}/$subDirName"
                  val graphRootDir    = s"$baseDir/graphs"
                  val ggdFolder       = s"$baseDir/ggds"
                  val finalOutputPath = s"$baseDir/shiner_output"
                  val logDir          = s"$baseDir/logs"

                  Seq(graphRootDir, ggdFolder, finalOutputPath, logDir).foreach(p => fs.mkdirs(new HadoopPath(p)))

   
            val nodesFiltered = spark.read.format("parquet").load(cfg.nodesFinalParquet).filter(col(cfg.nodePartCol) === lit(cfg.partition))
            val relsFiltered  = spark.read.format("parquet").load(cfg.relsFinalParquet).filter(col(cfg.nodePartCol) === lit(cfg.partition))

            val allNodeLabels      = nodesFiltered.select(col("label")).distinct().as[String].collect().toList
            val allEdgeLabels      = relsFiltered.select(col("label")).distinct().as[String].collect().toList
            val availableEdgeTypes = allEdgeLabels.toSet
            val availableNodeTypes = allNodeLabels.toSet

            val (ggdNodeLabels, ggdEdgeLabels, ggdRestrictions) = extractLabelsAndRestrictionsFromConstraints(cfg.constraintsJsonl)

            val effectiveNodeLabels = (allNodeLabels.toSet ++ ggdNodeLabels).toList
            val effectiveEdgeLabels = (allEdgeLabels.toSet ++ ggdEdgeLabels).toList
            val newNodeLabels       = ggdNodeLabels -- allNodeLabels.toSet
            val newEdgeLabels       = ggdEdgeLabels -- allEdgeLabels.toSet

            val propSchema = MapType(StringType, StringType)

            val nShiner = nodesFiltered.select(col("id"), col("label"), from_json(col("properties"), propSchema).as("properties")).cache()

            val edgesToReverse = cfg.edgeTypesToReverse
            val eShiner = relsFiltered.select(
                  col("id"),
                  when(col("label").isin(edgesToReverse.toSeq: _*), col("toId")).otherwise(col("fromId")).as("fromId"),
                  when(col("label").isin(edgesToReverse.toSeq: _*), col("fromId")).otherwise(col("toId")).as("toId"),
                  col("label"),
                  from_json(col("properties"), propSchema).as("properties")
            ).cache()

            println(s"[BATCH] partition=${cfg.partition}: ${nShiner.count()} nodes, ${eShiner.count()} edges")


            import scala.collection.JavaConverters._
            
            val allEdgeRestrictionsJson: List[String] = eShiner.as("r")
                  .join(nShiner.as("s"), col("r.fromId") === col("s.id"))
                  .join(nShiner.as("d"), col("r.toId")   === col("d.id"))
                  .select(col("r.label"), col("s.label").as("srcLabel"), col("d.label").as("dstLabel"))
                  .distinct()
                  .toLocalIterator().asScala
                  .map(row => s"""{"connLabel":"${row.getString(0)}","sourceLabel":"${row.getString(1)}","destinationLabel":"${row.getString(2)}"}""").toList

            val allRules = scala.io.Source.fromFile(cfg.constraintsJsonl).getLines().filter(_.trim.nonEmpty).toList

            val applicableRules: List[String] = if (availableEdgeTypes.isEmpty) {
                  println(s"[INFO] No edges in part=${cfg.partition} — skipping all ${allRules.size} GGDs")
                  List.empty
            } else {
                  allRules.filter { line =>
                        val lhsEdges = lhsEdgeLabelsOf(line)
                        val lhsNodes = lhsNodeLabelsOf(line)
                        (lhsEdges.isEmpty || lhsEdges.exists(availableEdgeTypes.contains)) &&
                        (lhsNodes.isEmpty || lhsNodes.forall(availableNodeTypes.contains))
                  }
            }
            println(s"[INFO] part=${cfg.partition}: Applicable GGDs: ${applicableRules.size} / ${allRules.size}")


            if (applicableRules.isEmpty) {
                  println(s"[INFO] part=${cfg.partition}: No applicable GGDs — writing original data, skipping sHINER")
                  (effectiveNodeLabels ++ effectiveEdgeLabels).distinct.foreach { l =>
                        val outDir = s"$finalOutputPath/$l"
                        fs.mkdirs(new HadoopPath(outDir))
                        
                        if (effectiveEdgeLabels.contains(l))
                              writeJsonArrayStreaming(eShiner.filter(col("label") === lit(l)).select("fromId","id","label","toId","properties"), s"$outDir/data.json", fs)
                        else
                              writeJsonArrayStreaming(nShiner.filter(col("label") === lit(l)).select("id","label","properties"), s"$outDir/data.json", fs)
                  }
                  PartCtx(cfg, baseDir, ggdFolder, finalOutputPath, nShiner, eShiner, effectiveNodeLabels, effectiveEdgeLabels, newNodeLabels, newEdgeLabels, Seq.empty, Seq.empty, noGgds = true)

            } else {
                  val classifiedGgds: Seq[GgdInfo] = applicableRules.zipWithIndex.map { case (line, idx) => GgdInfo(line, idx, countHops(line)) }
                  val sortedGgds = classifiedGgds.sortBy(_.hops)

                  val totalEdgeCount = eShiner.count()
                  val numBatches = if (totalEdgeCount > cfg.subgraphThreshold) math.min(math.ceil(totalEdgeCount.toDouble / cfg.subgraphThreshold).toInt, 8) else 1
                  if (numBatches > 1) println(s"[INFO] part=${cfg.partition}: exceeds threshold — splitting into $numBatches batches")

                  val rhsAdditionsByGgd: Seq[(GgdInfo, Set[String], Set[String], Set[EdgeRestr])] =
                        sortedGgds.map { info =>
                              val (n, e, r) = decoratedRhsAdditions(info.line, s"__ggd${info.index}")
                              (info, n, e, r)
                        }
                  val decoratedNodeLabels = rhsAdditionsByGgd.flatMap(_._2).toSet
                  val decoratedEdgeLabels = rhsAdditionsByGgd.flatMap(_._3).toSet
                  val decoratedRestrictions = rhsAdditionsByGgd.flatMap(_._4).toSet

                  val vJsonFull = (effectiveNodeLabels ++ decoratedNodeLabels).map(l => s""""$l"""").mkString(", ")
                  val eJsonFull = (effectiveEdgeLabels ++ decoratedEdgeLabels).map(l => s""""$l"""").mkString(", ")

                  val fullRestrictionsJson = (
                        allEdgeRestrictionsJson ++
                        ggdRestrictions.filter(r => newEdgeLabels.contains(r.connLabel)).map(r => s"""{"connLabel":"${r.connLabel}","sourceLabel":"${r.srcLabel}","destinationLabel":"${r.dstLabel}"}""") ++
                        decoratedRestrictions.map(r => s"""{"connLabel":"${r.connLabel}","sourceLabel":"${r.srcLabel}","destinationLabel":"${r.dstLabel}"}""")
                  ).mkString(", ")

                  val batchGraphs: Seq[(Int, String, String)] = splitIntoBatches(nShiner, eShiner, numBatches).zipWithIndex.map { case ((bNodes, bEdges), batchIdx) =>
                        val graphId   = if (numBatches == 1) s"p${cfg.partition}_full_graph" else s"p${cfg.partition}_full_graph_b$batchIdx"
                        val graphName = graphId
                        val gPath     = new File(s"$graphRootDir/$graphId").getAbsolutePath
                        new java.io.File(gPath).mkdirs()

                        effectiveNodeLabels.foreach { l =>
                              val lp = s"$gPath/$l"; new java.io.File(lp).mkdirs()
                              if (newNodeLabels.contains(l)) writeEmptyJsonArray(s"$lp/data.json", fs)
                              else writeJsonArrayStreaming(bNodes.filter(col("label") === lit(l)), s"$lp/data.json", fs)
                        }
                        effectiveEdgeLabels.foreach { l =>
                              val lp = s"$gPath/$l"; new java.io.File(lp).mkdirs()
                              if (newEdgeLabels.contains(l)) writeEmptyJsonArray(s"$lp/data.json", fs)
                              else writeJsonArrayStreaming(bEdges.filter(col("label") === lit(l)), s"$lp/data.json", fs)
                        }
                        (decoratedNodeLabels ++ decoratedEdgeLabels).foreach { l =>
                              val lp = s"$gPath/$l"; new java.io.File(lp).mkdirs()
                              writeEmptyJsonArray(s"$lp/data.json", fs)
                        }
                        writeLocalFile(s"$gPath/config.json", s"""{"graphName":"$graphName","graphRootDir":"$gPath","vertexLabels":[$vJsonFull],"edgeLabels":[$eJsonFull],"pathLabels":[],"edgeRestrictions":[$fullRestrictionsJson],"pathRestrictions":[]}""")
                        (batchIdx, gPath, graphName)
                  }

                  PartCtx(cfg, baseDir, ggdFolder, finalOutputPath, nShiner, eShiner, effectiveNodeLabels, effectiveEdgeLabels, newNodeLabels, newEdgeLabels, sortedGgds, batchGraphs, noGgds = false, ggdRestrictions = ggdRestrictions, allEdgeRestrictionsJson = allEdgeRestrictionsJson)
            }
      }

      case class WorkItem(partition: Int, info: GgdInfo, batchIdx: Int, graphName: String, ggdId: String, bGgdDir: String, bOutPath: String)

      val applicablePairs: Seq[(PartCtx, GgdInfo)] =
            partCtxs.filterNot(_.noGgds).flatMap(pc => pc.sortedGgds.map(info => (pc, info)))

      if (applicablePairs.isEmpty) {
            println("[BATCH] No applicable GGDs in any partition of this batch — nothing to run")
            return partCtxs.map { pc =>
                  pc.nShiner.unpersist(); pc.eShiner.unpersist()
                  pc.cfg.partition -> RunResult(exitCode = 0, hopSummaries = Seq.empty)
            }.toMap
      }

      val firstCfg = cfgs.head
      val batchTag = cfgs.map(_.partition).sorted.mkString("-")

      val sharedShinerOutput = s"${firstCfg.outDir}/batch_shiner_output_$batchTag"
      fs.mkdirs(new HadoopPath(sharedShinerOutput))
      val outputJsonLink = java.nio.file.Paths.get(s"${firstCfg.outDir}/output_json")

      if (!java.nio.file.Files.exists(outputJsonLink))
            java.nio.file.Files.createSymbolicLink(outputJsonLink, java.nio.file.Paths.get(sharedShinerOutput))

      val ggdRuntimesByPart = scala.collection.mutable.Map.empty[Int, scala.collection.mutable.Map[Int, Double]]
      val ggdTimedOutByPart = scala.collection.mutable.Map.empty[Int, scala.collection.mutable.Set[Int]]
      val ggdOutputsByPart  = scala.collection.mutable.Map.empty[Int, scala.collection.mutable.ListBuffer[(String, String, Int)]]
      val exitByPart        = scala.collection.mutable.Map.empty[Int, Int]
      val startupOverheadByPart = scala.collection.mutable.Map.empty[Int, Double]

      val pristineLhsEdgePaths: Map[(Int, String, Int), String] =
            (for {
                  (pc, info) <- applicablePairs
                  anchorVar  <- sharedAnchorVars(info.line).toSeq
                  binding    <- lhsEdgeBindingFor(info.line, anchorVar).toSeq
                  (batchIdx, gPath, _) <- pc.batchGraphs
            } yield {
                  val pristineDir = s"$gPath/${binding.edgeLabel}__pristine"
                  new java.io.File(pristineDir).mkdirs()
                  java.nio.file.Files.copy(
                        java.nio.file.Paths.get(s"$gPath/${binding.edgeLabel}/data.json"),
                        java.nio.file.Paths.get(s"$pristineDir/data.json"),
                        java.nio.file.StandardCopyOption.REPLACE_EXISTING
                  )
                  (pc.cfg.partition, binding.edgeLabel, batchIdx) -> s"$pristineDir/data.json"
            }).toMap

      applicablePairs.foreach { case (pc, info) =>
            val workItems      = scala.collection.mutable.ArrayBuffer.empty[WorkItem]
            val combinedScript = new StringBuilder()

            sharedAnchorVars(info.line).foreach { anchorVar =>
                  for {
                        binding <- lhsEdgeBindingFor(info.line, anchorVar)
                        reqs = anchorRequirements(info.line, anchorVar)
                        if reqs.nonEmpty
                  } {
                        val alreadySatisfiedIds = reqs.map { req =>
                              pc.eShiner.filter(col("label") === lit(req.edgeLabel))
                                    .select((if (req.anchorIsSrc) col("fromId") else col("toId")).as("id"))
                                    .distinct()
                        }.reduce((a, b) => a.join(b, Seq("id"), "inner"))

                        pc.batchGraphs.foreach { case (batchIdx, gPath, _) =>
                              pristineLhsEdgePaths.get((pc.cfg.partition, binding.edgeLabel, batchIdx)).foreach { pristinePath =>
                                    val pristine = spark.read.json(pristinePath)
                                    val anchorCol = if (binding.anchorIsSrc) "fromId" else "toId"
                                    val stillNeeded = pristine.join(alreadySatisfiedIds, pristine(anchorCol) === alreadySatisfiedIds("id"), "left_anti")
                                    writeJsonArrayStreaming(stillNeeded, s"$gPath/${binding.edgeLabel}/data.json", fs)
                              }
                        }
                  }
            }

            pc.batchGraphs.foreach { case (batchIdx, gPath, graphName) =>
                  val numBatchesForPart = pc.batchGraphs.size
                  val ggdId    = if (numBatchesForPart == 1) s"p${pc.cfg.partition}_ggd_${info.index}" else s"p${pc.cfg.partition}_ggd_${info.index}_b$batchIdx"
                  val bGgdDir  = new File(s"${pc.ggdFolder}/$ggdId").getAbsolutePath
                  val bOutPath = s"${pc.finalOutputPath}/$ggdId"
                  new java.io.File(bGgdDir).mkdirs()

                  val (thisNodeAdds, thisEdgeAdds, thisRestrAdds) = decoratedRhsAdditions(info.line, s"__ggd${info.index}")
                  val vJsonThis = (pc.effectiveNodeLabels ++ thisNodeAdds).map(l => s""""$l"""").mkString(", ")
                  val eJsonThis = (pc.effectiveEdgeLabels ++ thisEdgeAdds).map(l => s""""$l"""").mkString(", ")
                  val restrJsonThis = (
                        pc.allEdgeRestrictionsJson ++
                        pc.ggdRestrictions.filter(r => pc.newEdgeLabels.contains(r.connLabel)).map(r => s"""{"connLabel":"${r.connLabel}","sourceLabel":"${r.srcLabel}","destinationLabel":"${r.dstLabel}"}""") ++
                        thisRestrAdds.map(r => s"""{"connLabel":"${r.connLabel}","sourceLabel":"${r.srcLabel}","destinationLabel":"${r.dstLabel}"}""")
                  ).mkString(", ")
                  writeLocalFile(s"$gPath/config.json", s"""{"graphName":"$graphName","graphRootDir":"$gPath","vertexLabels":[$vJsonThis],"edgeLabels":[$eJsonThis],"pathLabels":[],"edgeRestrictions":[$restrJsonThis],"pathRestrictions":[]}""")
                  thisNodeAdds.foreach { l => val lp = s"$gPath/$l"; new java.io.File(lp).mkdirs(); if (!new File(s"$lp/data.json").exists()) writeEmptyJsonArray(s"$lp/data.json", fs) }
                  thisEdgeAdds.foreach { l => val lp = s"$gPath/$l"; new java.io.File(lp).mkdirs(); if (!new File(s"$lp/data.json").exists()) writeEmptyJsonArray(s"$lp/data.json", fs) }

                  val ggdName = s"ggd_${info.index}"
                  val decoratedLine = decorateNewRhsLabels(info.line, s"__ggd${info.index}")
                  writeLocalFile(s"$bGgdDir/$ggdName.json", transformGgd(decoratedLine, ggdName, graphName))
                  writeLocalFile(s"$bGgdDir/config.json", s"""{"path":"$bGgdDir/","names":["$ggdName"]}""")

                  combinedScript.append(s"\\j $gPath\n\\g $bGgdDir/config.json\n\\e\n\\v\n\\c $graphName,$bOutPath\n")
                  workItems += WorkItem(pc.cfg.partition, info, batchIdx, graphName, ggdId, bGgdDir, bOutPath)
            }
            combinedScript.append("\\q\n")

            val runCfgName = s"runconfig_p${pc.cfg.partition}_ggd${info.index}.json"
            val runCfg     = s"${firstCfg.outDir}/$runCfgName"
            val ggdLog     = s"${firstCfg.outDir}/shiner_p${pc.cfg.partition}_ggd${info.index}.log"
            val bootstrapGgdDir = workItems.head.bGgdDir

            writeLocalFile(runCfg, s"""{"query":"spark","database":"${firstCfg.outDir}/","ggds":"$bootstrapGgdDir/config.json","rawoath":"none","rawurl":"none","rawsave":"none","rawpath":"none","jdbcurl":"none","username":"none","pwd":"none"}""")

            println(s"\n[BATCH] Running sHINer for partition=${pc.cfg.partition} GGD ${info.index} (${workItems.size} batch job(s), timeout=${firstCfg.maxTimeoutMs / 1000}s)...")

            val subResult = runJarWithScriptTimeoutWithRetry(
                  firstCfg.shinerHome, firstCfg.shinerJarName, firstCfg.outDir,
                  runCfgName, combinedScript.toString, ggdLog,
                  firstCfg.maxTimeoutMs, firstCfg.subprocessHeapGb
            )
            startupOverheadByPart(pc.cfg.partition) = startupOverheadByPart.getOrElse(pc.cfg.partition, 0.0) + subResult.startupOverheadSeconds

            val perJobSecondsSeq: Seq[Double] =
                  if (subResult.reasoningDurationsSeconds.size == workItems.size) {
                        subResult.reasoningDurationsSeconds
                  } else {
                        val fallbackTotal =
                              if (subResult.reasoningDurationsSeconds.nonEmpty) subResult.reasoningDurationsSeconds.sum
                              else 0.0
                        val evenShare = if (workItems.nonEmpty) fallbackTotal / workItems.size else 0.0
                        Seq.fill(workItems.size)(evenShare)
                  }

            workItems.zip(perJobSecondsSeq).foreach { case (item, perJobSeconds) =>
                  val rt = ggdRuntimesByPart.getOrElseUpdate(item.partition, scala.collection.mutable.Map.empty)
                  rt(item.info.index) = rt.getOrElse(item.info.index, 0.0) + perJobSeconds

                  val outputExists = fs.exists(new HadoopPath(item.bOutPath))
                  val outs = ggdOutputsByPart.getOrElseUpdate(item.partition, scala.collection.mutable.ListBuffer.empty)

                  if (subResult.exitCode == -1 && !outputExists) {
                        val to = ggdTimedOutByPart.getOrElseUpdate(item.partition, scala.collection.mutable.Set.empty)
                        to += item.info.index
                        println(s"  TIMEOUT — partition=${item.partition} GGD ${item.info.index} logged as infeasible")

                        if (exitByPart.getOrElse(item.partition, 0) == 0)
                              exitByPart(item.partition) = -1

                  } else if (subResult.exitCode != 0 && !outputExists) {
                        println(s"  WARN exit=${subResult.exitCode} for partition=${item.partition} GGD ${item.info.index}")

                        if (exitByPart.getOrElse(item.partition, 0) == 0)
                              exitByPart(item.partition) = subResult.exitCode

                  } else {
                        outs += ((item.bOutPath, item.graphName, item.info.index))
                  }
            }
      }

      val emptyMap = typedLit(Map.empty[String, String])

      val results: Map[Int, RunResult] = partCtxs.map { pc =>
            val p = pc.cfg.partition

            if (!pc.noGgds) {
            val ggdOutputs = ggdOutputsByPart.getOrElse(p, scala.collection.mutable.ListBuffer.empty)

            (pc.effectiveNodeLabels ++ pc.effectiveEdgeLabels).distinct.foreach { l =>
                  val labelDir      = s"${pc.finalOutputPath}/$l"
                  val finalDataPath = new HadoopPath(s"$labelDir/data.json")
                  fs.mkdirs(new HadoopPath(labelDir))

                  val inferredDfs = ggdOutputs.flatMap { case (outPath, gName, ggdIdx) =>
                        val decoratedFp = new HadoopPath(s"$outPath/$gName/${l}__ggd$ggdIdx")
                        val fp = if (fs.exists(decoratedFp)) decoratedFp else new HadoopPath(s"$outPath/$gName/$l")
                        if (fs.exists(fp)) {
                              val rawDf = spark.read.json(fp.toString)
                              if (rawDf.columns.nonEmpty) {
                                    var df = rawDf
                                    if (df.columns.contains("label")) df = df.filter(col("label").isNotNull)
                                    if (df.columns.contains("fromId") && df.columns.contains("toId"))
                                          df = df.filter(col("fromId") =!= col("toId"))
                                    Some(df)
                              } else None

                        } else {
                              None
                        }
                  }.toList

                  val unionedOpt = 
                        if (inferredDfs.isEmpty) 
                              None 
                        else 
                              Some(inferredDfs.reduce(_ union _))



                  unionedOpt match {
                        case Some(rawInferred) if !rawInferred.isEmpty =>
                              val inferredDF = rawInferred.withColumn("label", lit(l))

                              if (pc.effectiveEdgeLabels.contains(l)) {
                                    val origDF = pc.eShiner.filter(col("label") === lit(l))
                                    val infFixed = (
                                          if (inferredDF.columns.contains("id")) 
                                                inferredDF.withColumn("id", col("id").cast("string"))

                                          else 
                                                inferredDF.withColumn("id", lit(null).cast("string"))).select(col("fromId").cast("long"), col("id"), col("label"), col("toId").cast("long"))
                                    
                                    val origFixed = origDF.select(col("fromId").cast("long"), col("id").cast("string").as("id"), col("label"), col("toId").cast("long"))
                                    val deduped = infFixed.union(origFixed).dropDuplicates("fromId","toId","label")
                                          .join(origDF.select(col("id").cast("string").as("id"), col("properties")), Seq("id"), "left")
                                          .withColumn("properties", coalesce(col("properties"), emptyMap))
                                    
                                    
                                    writeJsonArrayStreaming(deduped, finalDataPath.toString, fs)

                              } else {
                                    val origDF = pc.nShiner.filter(col("label") === lit(l))
                                    val infFixed = (
                                          if (inferredDF.columns.contains("id")) 
                                                inferredDF.withColumn("id", col("id").cast("string"))

                                          else inferredDF.withColumn("id", lit(null).cast("string")))
                                                .select(col("id"), col("label"))

                                    val origFixed = origDF.select(col("id").cast("string").as("id"), col("label"))
                                    val deduped = infFixed.union(origFixed).dropDuplicates("id")
                                          .join(origDF.select(col("id").cast("string").as("id"), col("properties")), Seq("id"), "left")
                                          .withColumn("properties", coalesce(col("properties"), emptyMap))
                                    
                                    
                                    writeJsonArrayStreaming(deduped, finalDataPath.toString, fs)
                              }

                        case _ =>
                              val origOnly =
                                    if (pc.effectiveEdgeLabels.contains(l))
                                          pc.eShiner.filter(col("label") === lit(l)).select("fromId","id","label","toId","properties")
                                    else
                                          pc.nShiner.filter(col("label") === lit(l)).select("id","label","properties")
                              
                              
                              writeJsonArrayStreaming(origOnly, finalDataPath.toString, fs)
                  }
            }
            }

      pc.nShiner.unpersist(); pc.eShiner.unpersist()
      println(s"[BATCH] Finished processing for partition=$p")

      val runtimes  = ggdRuntimesByPart.getOrElse(p, scala.collection.mutable.Map.empty)
      val timedOuts = ggdTimedOutByPart.getOrElse(p, scala.collection.mutable.Set.empty)

      val hopSummaries: Seq[ReasoningMetrics.HopSummary] = pc.sortedGgds
            .groupBy(_.hops)
            .map { case (hop, infos) =>
                  val totalSec = infos.map(i => runtimes.getOrElse(i.index, 0.0)).sum
                  val timedOut = infos.count(i => timedOuts.contains(i.index))
                  
                  ReasoningMetrics.HopSummary(
                        hop = hop, ggdCount = infos.size, completedCount = infos.size - timedOut,
                        timedOutCount = timedOut, totalRuntimeSeconds = totalSec, ggdIndices = infos.map(_.index).sorted
                  )
            }.toSeq.sortBy(_.hop)

            val exitCode = exitByPart.getOrElse(p, 0)
            val startupForThisPart = startupOverheadByPart.getOrElse(p, 0.0)

            p -> RunResult(exitCode = exitCode, hopSummaries = hopSummaries, startupOverheadSeconds = startupForThisPart, pureReasoningSeconds = runtimes.values.sum)
    }.toMap

    results
  }

      private def runJarWithScriptTimeoutWithRetry(
            home: String, jar: String, configDir: String, configFile: String,
            script: String, logPath: String, timeoutMs: Long,
            heapGb: Int = 175, coresPerPartition: Int = 0
      ): SubprocessResult = {
            val first = runJarWithScriptTimeout(home, jar, configDir, configFile, script, logPath, timeoutMs, heapGb, coresPerPartition)
            if (first.exitCode == 0) {
                  first
            } else {
                  val retryLogPath = logPath.replaceAll("\\.log$", "") + "_retry.log"
                  println(s"[RETRY] sHINer subprocess exited with code ${first.exitCode} (log: $logPath) -- retrying once (log: $retryLogPath)")
                  val second = runJarWithScriptTimeout(home, jar, configDir, configFile, script, retryLogPath, timeoutMs, heapGb, coresPerPartition)
                  println(if (second.exitCode == 0) s"[RETRY] Succeeded on retry" else s"[RETRY] Failed again on retry (exit=${second.exitCode}) -- keeping retry result")
                  second
            }
      }

      private def runJarWithScriptTimeout(
            home: String,
            jar: String,
            configDir: String,
            configFile: String,
            script: String,
            logPath: String,
            timeoutMs: Long,
            heapGb: Int = 175,
            coresPerPartition: Int = 0

      ): SubprocessResult = {

      val jarPath = new File(home, jar).getAbsolutePath
      val masterOpt = if (coresPerPartition > 0) Seq(s"-Dspark.master=local[$coresPerPartition]") else Seq.empty
      
      val cmd = Seq("java", s"-Xmx${heapGb}G",
            "-XX:+UseG1GC", "-XX:MaxGCPauseMillis=500",
            "-XX:G1HeapRegionSize=32m", "-XX:InitiatingHeapOccupancyPercent=35") ++ masterOpt ++ Seq(
            "-Dspark.sql.shuffle.partitions=32",
            "-Dspark.memory.fraction=0.95", "-Dspark.memory.storageFraction=0.75",
            s"-Dspark.local.dir=${sys.props.getOrElse("java.io.tmpdir", "/tmp")}",
            "-Dspark.executor.heartbeatInterval=300s", "-Dspark.network.timeout=7200s",
            "-Dspark.executor.heartbeat.timeout=7200s",
            "-Dspark.rdd.compress=true", "-Dspark.cleaner.periodicGC.interval=30s",
            "-Dspark.cleaner.referenceTracking.blocking=true",
            "-Dspark.shuffle.compress=true", "-Dspark.shuffle.spill.compress=true",
            "-jar", jarPath, configFile)

      val pb = new ProcessBuilder(cmd: _*)
            .directory(new File(configDir))
            .redirectErrorStream(true)

      val launchNs  = System.nanoTime()
      val process   = pb.start()
      val logWriter = new PrintWriter(new File(logPath))



    @volatile var firstOutputNs: Long = -1L
    @volatile var reasoningStartNs: Long = -1L
    @volatile var firstReasoningStartNs: Long = -1L
    @volatile var lastReasoningEndNs: Long = -1L

    val reasoningDurations = scala.collection.mutable.ArrayBuffer.empty[Double]

    val logThread = new Thread(new Runnable {
            def run(): Unit = {
                  val reader = new java.io.BufferedReader(new java.io.InputStreamReader(process.getInputStream))
                  var line: String = null
                  
                  while ({ line = reader.readLine(); line != null }) {
                        if (firstOutputNs < 0 && engineLogLinePat.findFirstIn(line).isDefined)
                              firstOutputNs = System.nanoTime()

                        if (reasoningStartNs < 0 && reasoningStartPat.findFirstIn(line).isDefined) {
                              reasoningStartNs = System.nanoTime()
                              if (firstReasoningStartNs < 0) 
                                    firstReasoningStartNs = reasoningStartNs

                        } else if (reasoningStartNs > 0 && reasoningEndPat.findFirstIn(line).isDefined) {
                              val endNs = System.nanoTime()
                              reasoningDurations += (endNs - reasoningStartNs) / 1e9
                              lastReasoningEndNs = endNs
                              reasoningStartNs = -1L
                        }

                        println(s"[sHINER] $line")
                        logWriter.println(line); logWriter.flush()
                  }
            }
      })
      logThread.start()

      val out = new BufferedWriter(new OutputStreamWriter(process.getOutputStream))
      try {
            script.split("\n").foreach { line =>

                  if (process.isAlive) {
                        out.write(line); out.newLine(); out.flush()
                        Thread.sleep(500)
                  }
            }

      } catch { case e: Exception => println(s"Script send error: ${e.getMessage}") }
      finally { out.close() }

      def startupOverhead(): Double =
            if (firstOutputNs > 0) 
                  (firstOutputNs - launchNs) / 1e9 
            else 
                  0.0

      val finished = process.waitFor(timeoutMs, TimeUnit.MILLISECONDS)
      if (!finished) {
            println(s"[TIMEOUT] sHINer killed after ${timeoutMs}ms")
            process.destroyForcibly()
            logWriter.println(s"[TIMEOUT] Process killed after ${timeoutMs}ms")
            logWriter.close()
            logThread.join(5000)
            return SubprocessResult(-1, startupOverhead(), reasoningDurations.toSeq, firstReasoningStartNs, lastReasoningEndNs)
      }

      val exitCode = process.exitValue()
      logThread.join()
      logWriter.close()
      SubprocessResult(exitCode, startupOverhead(), reasoningDurations.toSeq, firstReasoningStartNs, lastReasoningEndNs)
      }
}
