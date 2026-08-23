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
      private case class EdgeRestr(connLabel: String, srcLabel: String, dstLabel: String)

      private case class GgdInfo(
            line:  String,
            index: Int,
            hops:  Int
      )


      private def extractLabelsAndRestrictionsFromConstraints(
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
            coresPerPartition: Int    = 0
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
                  os.write("[\n".getBytes(StandardCharsets.UTF_8))
                  val it = df.toJSON.toLocalIterator()
                  var first = true
                  while (it.hasNext) {
                        val line = it.next()
                        if (!first) os.write(",\n".getBytes(StandardCharsets.UTF_8))
                        os.write(line.getBytes(StandardCharsets.UTF_8))
                        first = false
                  }
                  os.write("\n]\n".getBytes(StandardCharsets.UTF_8))

            } finally { os.close() }
      }

      private def writeEmptyJsonArray(outFile: String, fs: FileSystem): Unit = {
            val outPath = new HadoopPath(outFile)

            if (fs.exists(outPath)) fs.delete(outPath, false)
                  val os = fs.create(outPath, true)

            try { os.write("[]\n".getBytes(StandardCharsets.UTF_8)) } 
            finally { os.close() }
      }

      case class RunResult(
            exitCode: Int,
            hopSummaries: Seq[ReasoningMetrics.HopSummary],
            startupOverheadSeconds: Double = 0.0,
            pureReasoningSeconds: Double = 0.0,
            firstReasoningStartNs: Long = -1L,
            lastReasoningEndNs: Long = -1L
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
            val graphRootDir    = s"$baseDir/graphs"        // one subdir per GGD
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
            
            return RunResult(exitCode = 0, hopSummaries = Seq.empty)
      }

      val classifiedGgds: Seq[GgdInfo] = applicableRules.zipWithIndex.map { case (line, idx) =>
            GgdInfo(line, idx, countHops(line))
      }

      val hopDist = classifiedGgds.groupBy(_.hops).mapValues(_.size).toList.sortBy(_._1)
            println(s"[INFO] Hop distribution: ${hopDist.map { case (h, n) => s"$h-hop:$n" }.mkString(", ")}")

      
      val sortedGgds = classifiedGgds.sortBy(_.hops)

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

      val ggdOutputs = scala.collection.mutable.ListBuffer.empty[(String, String)]
      val ggdRuntimes  = scala.collection.mutable.Map.empty[Int, Double]
      val ggdTimedOuts = scala.collection.mutable.Set.empty[Int]


      val totalNodeCount = nShiner.count()
      val totalEdgeCount = eShiner.count()
      println(s"[INFO] Full graph for $subDirName: $totalNodeCount nodes, $totalEdgeCount edges")

      val numBatches =

            if (totalEdgeCount > cfg.subgraphThreshold)
                  math.min(math.ceil(totalEdgeCount.toDouble / cfg.subgraphThreshold).toInt, 8)
            else 1



      if (numBatches > 1)
            println(s"[INFO] Full graph exceeds threshold — splitting into $numBatches batches (threshold=${cfg.subgraphThreshold})")

      val nodeLabelsEmpty = newNodeLabels
      val edgeLabelsEmpty = newEdgeLabels

      val fullRestrictionsJson = (
            allEdgeRestrictionsJson ++
            ggdRestrictions
                  .filter(r => edgeLabelsEmpty.contains(r.connLabel))
                  .map(r => s"""{"connLabel":"${r.connLabel}","sourceLabel":"${r.srcLabel}","destinationLabel":"${r.dstLabel}"}""")
      ).mkString(", ")

      val vJsonFull = effectiveNodeLabels.map(l => s""""$l"""").mkString(", ")
      val eJsonFull = effectiveEdgeLabels.map(l => s""""$l"""").mkString(", ")

      val batchGraphs: Seq[(Int, String, String)] =
            splitIntoBatches(nShiner, eShiner, numBatches).zipWithIndex.map { case ((bNodes, bEdges), batchIdx) =>

                  val graphId   = if (numBatches == 1) 
                        "full_graph" 
                  else 
                        s"full_graph_b$batchIdx"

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
                  else 
                        writeJsonArrayStreaming(bEdges.filter(col("label") === lit(l)), s"$lp/data.json", fs)
                  }

                  writeLocalFile(s"$gPath/config.json", s"""{"graphName":"$graphName","graphRootDir":"$gPath","vertexLabels":[$vJsonFull],"edgeLabels":[$eJsonFull],"pathLabels":[],"edgeRestrictions":[$fullRestrictionsJson],"pathRestrictions":[]}""")
                  (batchIdx, gPath, graphName)
            }


            case class WorkItem(info: GgdInfo, batchIdx: Int, graphName: String, ggdId: String, bGgdDir: String, bOutPath: String)

            val workItems      = scala.collection.mutable.ArrayBuffer.empty[WorkItem]
            val combinedScript = new StringBuilder()

            sortedGgds.foreach { info => println(s"\n[GGD ${info.index}] ${info.hops}-hop | timeout=${cfg.maxTimeoutMs / 1000}s")

            batchGraphs.foreach { case (batchIdx, gPath, graphName) =>

                  val ggdId   = if (numBatches == 1) s"ggd_${info.index}" else s"ggd_${info.index}_b$batchIdx"
                  val bGgdDir = new File(s"$ggdFolder/$ggdId").getAbsolutePath
                  val bOutPath = s"$finalOutputPath/$ggdId"

                  new java.io.File(bGgdDir).mkdirs()

                  val ggdName = s"ggd_${info.index}"
                  writeLocalFile(s"$bGgdDir/$ggdName.json", transformGgd(info.line, ggdName, graphName))
                  writeLocalFile(s"$bGgdDir/config.json", s"""{"path":"$bGgdDir/","names":["$ggdName"]}""")

                  val batchTag = if (numBatches == 1) "" else s" batch $batchIdx/${numBatches - 1}"
                  println(s"  Queuing sHINer$batchTag into the shared session...")

                  combinedScript.append(s"\\j $gPath\n\\g $bGgdDir/config.json\n\\e\n\\v\n\\c $graphName,$bOutPath\n")
                  workItems += WorkItem(info, batchIdx, graphName, ggdId, bGgdDir, bOutPath)
            }
      }
      combinedScript.append("\\q\n")




      val combinedRunCfgName = "runconfig_combined.json"
      val combinedRunCfg     = s"$baseDir/$combinedRunCfgName"
      val combinedLog        = s"$logDir/shiner_combined.log"
      val bootstrapGgdDir    = workItems.headOption.map(_.bGgdDir).getOrElse(ggdFolder)
      
      writeLocalFile(combinedRunCfg, s"""{"query":"spark","database":"$baseDir/","ggds":"$bootstrapGgdDir/config.json","rawoath":"none","rawurl":"none","rawsave":"none","rawpath":"none","jdbcurl":"none","username":"none","pwd":"none"}""")
      println(s"\nRunning ONE shared sHINer session for ${workItems.size} GGD/batch job(s) (timeout=${cfg.maxTimeoutMs / 1000}s)...")

      val runStart  = System.nanoTime()
      val subResult = runJarWithScriptTimeout(
            cfg.shinerHome, cfg.shinerJarName, baseDir,
            combinedRunCfgName, combinedScript.toString, combinedLog,
            cfg.maxTimeoutMs, cfg.subprocessHeapGb, cfg.coresPerPartition
      )

      val runSeconds = (System.nanoTime() - runStart) / 1e9
      totalStartupOverheadSeconds += subResult.startupOverheadSeconds
      totalPureReasoningSeconds += subResult.reasoningDurationsSeconds.sum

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
                  infeasibleLog.println(s"INFEASIBLE\tggdIndex=${item.info.index}\thops=${item.info.hops}\tbatch=${item.batchIdx}\ttimeoutMs=${cfg.maxTimeoutMs}")
                  infeasibleLog.flush()

                  if (aggregatedExit == 0) aggregatedExit = -1

            } else if (subResult.exitCode != 0 && !outputExists) {
                  println(s"  WARN exit=${subResult.exitCode} for GGD ${item.info.index}")
                  if (aggregatedExit == 0) aggregatedExit = subResult.exitCode

            } else {
                  println(s"  OK — GGD ${item.info.index}")
                  ggdOutputs += ((item.bOutPath, item.graphName))
            }
      }

      infeasibleLog.close()

      println("\n--- Consolidation & Deduplication ---")
      val emptyMap = typedLit(Map.empty[String, String])

      (effectiveNodeLabels ++ effectiveEdgeLabels).distinct.foreach { l =>
            val labelDir      = s"$finalOutputPath/$l"
            val finalDataPath = new HadoopPath(s"$labelDir/data.json")
            fs.mkdirs(new HadoopPath(labelDir))

            val inferredDfs = ggdOutputs.flatMap { case (_, gName) =>
            val p = new HadoopPath(s"$finalOutputPath/$gName/$l")

            if (fs.exists(p)) {
                  val df = spark.read.json(p.toString)
                  if (df.columns.nonEmpty) 
                        Some(df) 
                  else 
                        None

            } else {
                  None
            }

            }.toList



      val unionedOpt = if (inferredDfs.isEmpty)
          None
      else {
          // Different GGDs' inferred-edge JSON for the same label can have
          // slightly different inferred schemas (e.g. some include a raw
          // "label" column, some don't) since Spark infers each file's
          // schema independently. A plain `union` throws on column-count
          // mismatch; pad missing columns with null (by name) instead —
          // safe here since any raw "label" column gets overwritten by
          // withColumn("label", lit(l)) right after this block anyway.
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
                        val origDF = eShiner.filter(col("label") === lit(l))
                        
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
                              .join(origDF.select(col("id").cast("string").as("id"), col("properties")), Seq("id"), "left")
                              .withColumn("properties", coalesce(col("properties"), emptyMap))


                        writeJsonArrayStreaming(deduped, finalDataPath.toString, fs)


                  } else {
                        val origDF = nShiner.filter(col("label") === lit(l))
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


                        writeJsonArrayStreaming(deduped, finalDataPath.toString, fs)
                  }

                  case _ => val origOnly = 

                  if (effectiveEdgeLabels.contains(l))
                        eShiner.filter(col("label") === lit(l)).select("fromId","id","label","toId","properties")
                  else
                        nShiner.filter(col("label") === lit(l)).select("id","label","properties")

                        writeJsonArrayStreaming(origOnly, finalDataPath.toString, fs)
                  }
      }

      nShiner.unpersist()
      eShiner.unpersist()
      println(s"Finished processing for $subDirName")

      val hopSummaries: Seq[ReasoningMetrics.HopSummary] = sortedGgds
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
                  firstReasoningStartNs = subResult.firstReasoningStartNs,
                  lastReasoningEndNs = subResult.lastReasoningEndNs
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
                  noGgds: Boolean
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

                  val vJsonFull = effectiveNodeLabels.map(l => s""""$l"""").mkString(", ")
                  val eJsonFull = effectiveEdgeLabels.map(l => s""""$l"""").mkString(", ")

                  val fullRestrictionsJson = (
                        allEdgeRestrictionsJson ++
                        ggdRestrictions.filter(r => newEdgeLabels.contains(r.connLabel)).map(r => s"""{"connLabel":"${r.connLabel}","sourceLabel":"${r.srcLabel}","destinationLabel":"${r.dstLabel}"}""")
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
                        writeLocalFile(s"$gPath/config.json", s"""{"graphName":"$graphName","graphRootDir":"$gPath","vertexLabels":[$vJsonFull],"edgeLabels":[$eJsonFull],"pathLabels":[],"edgeRestrictions":[$fullRestrictionsJson],"pathRestrictions":[]}""")
                        (batchIdx, gPath, graphName)
                  }

                  PartCtx(cfg, baseDir, ggdFolder, finalOutputPath, nShiner, eShiner, effectiveNodeLabels, effectiveEdgeLabels, newNodeLabels, newEdgeLabels, sortedGgds, batchGraphs, noGgds = false)
            }
      }

      case class WorkItem(partition: Int, info: GgdInfo, batchIdx: Int, graphName: String, ggdId: String, bGgdDir: String, bOutPath: String)
      val workItems      = scala.collection.mutable.ArrayBuffer.empty[WorkItem]
      val combinedScript = new StringBuilder()

      partCtxs.filterNot(_.noGgds).foreach { pc =>
            pc.sortedGgds.foreach { info =>
                  pc.batchGraphs.foreach { case (batchIdx, gPath, graphName) =>
                        val numBatchesForPart = pc.batchGraphs.size
                        val ggdId    = if (numBatchesForPart == 1) s"p${pc.cfg.partition}_ggd_${info.index}" else s"p${pc.cfg.partition}_ggd_${info.index}_b$batchIdx"
                        val bGgdDir  = new File(s"${pc.ggdFolder}/$ggdId").getAbsolutePath
                        val bOutPath = s"${pc.finalOutputPath}/$ggdId"
                        new java.io.File(bGgdDir).mkdirs()

                        val ggdName = s"ggd_${info.index}"
                        writeLocalFile(s"$bGgdDir/$ggdName.json", transformGgd(info.line, ggdName, graphName))
                        writeLocalFile(s"$bGgdDir/config.json", s"""{"path":"$bGgdDir/","names":["$ggdName"]}""")

                        combinedScript.append(s"\\j $gPath\n\\g $bGgdDir/config.json\n\\e\n\\v\n\\c $graphName,$bOutPath\n")
                        workItems += WorkItem(pc.cfg.partition, info, batchIdx, graphName, ggdId, bGgdDir, bOutPath)
                  }
            }
      }

      if (workItems.isEmpty) {
            println("[BATCH] No applicable GGDs in any partition of this batch — nothing to run")
            return partCtxs.map { pc =>
                  pc.nShiner.unpersist(); pc.eShiner.unpersist()
                  pc.cfg.partition -> RunResult(exitCode = 0, hopSummaries = Seq.empty)
            }.toMap
      }

      combinedScript.append("\\q\n")

      val firstCfg           = cfgs.head
      val batchTag           = cfgs.map(_.partition).sorted.mkString("-")
      val combinedRunCfgName = s"runconfig_batch_$batchTag.json"
      val combinedRunCfg     = s"${firstCfg.outDir}/$combinedRunCfgName"
      val combinedLog        = s"${firstCfg.outDir}/shiner_batch_$batchTag.log"
      val bootstrapGgdDir    = workItems.head.bGgdDir

      writeLocalFile(combinedRunCfg, s"""{"query":"spark","database":"${firstCfg.outDir}/","ggds":"$bootstrapGgdDir/config.json","rawoath":"none","rawurl":"none","rawsave":"none","rawpath":"none","jdbcurl":"none","username":"none","pwd":"none"}""")

   
      val sharedShinerOutput = s"${firstCfg.outDir}/batch_shiner_output_$batchTag"
      fs.mkdirs(new HadoopPath(sharedShinerOutput))
      val outputJsonLink = java.nio.file.Paths.get(s"${firstCfg.outDir}/output_json")
      
      if (!java.nio.file.Files.exists(outputJsonLink))
            java.nio.file.Files.createSymbolicLink(outputJsonLink, java.nio.file.Paths.get(sharedShinerOutput))

      println(s"\n[BATCH] Running ONE shared sHINer session for ${workItems.size} GGD/batch job(s) across ${cfgs.size} partition(s) (timeout=${firstCfg.maxTimeoutMs / 1000}s)...")

      val subResult = runJarWithScriptTimeout(
            firstCfg.shinerHome, firstCfg.shinerJarName, firstCfg.outDir,
            combinedRunCfgName, combinedScript.toString, combinedLog,
            firstCfg.maxTimeoutMs, firstCfg.subprocessHeapGb
      )

      val perJobSecondsSeq: Seq[Double] =
            if (subResult.reasoningDurationsSeconds.size == workItems.size) {
                  subResult.reasoningDurationsSeconds

            } else {
                  val fallbackTotal = 
                        if (subResult.reasoningDurationsSeconds.nonEmpty) 
                              subResult.reasoningDurationsSeconds.sum 
                        else 
                              0.0
                  val evenShare = 
                        if (workItems.nonEmpty) 
                              fallbackTotal / workItems.size 
                        else 
                              0.0


                  Seq.fill(workItems.size)(evenShare)
            }


      val ggdRuntimesByPart = scala.collection.mutable.Map.empty[Int, scala.collection.mutable.Map[Int, Double]]
      val ggdTimedOutByPart = scala.collection.mutable.Map.empty[Int, scala.collection.mutable.Set[Int]]
      val ggdOutputsByPart  = scala.collection.mutable.Map.empty[Int, scala.collection.mutable.ListBuffer[(String, String)]]
      val exitByPart        = scala.collection.mutable.Map.empty[Int, Int]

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
                  outs += ((item.bOutPath, item.graphName))
            }
      }

      val emptyMap = typedLit(Map.empty[String, String])
      val minPartitionInBatch = cfgs.map(_.partition).min

      val results: Map[Int, RunResult] = partCtxs.map { pc =>
            val p = pc.cfg.partition

            if (!pc.noGgds) {
            val ggdOutputs = ggdOutputsByPart.getOrElse(p, scala.collection.mutable.ListBuffer.empty)

            (pc.effectiveNodeLabels ++ pc.effectiveEdgeLabels).distinct.foreach { l =>
                  val labelDir      = s"${pc.finalOutputPath}/$l"
                  val finalDataPath = new HadoopPath(s"$labelDir/data.json")
                  fs.mkdirs(new HadoopPath(labelDir))

                  val inferredDfs = ggdOutputs.flatMap { case (_, gName) =>
                        val fp = new HadoopPath(s"$sharedShinerOutput/$gName/$l")
                        if (fs.exists(fp)) {
                              val df = spark.read.json(fp.toString)
                              if (df.columns.nonEmpty) Some(df) 
                              else None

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
            val startupForThisPart = if (p == minPartitionInBatch) subResult.startupOverheadSeconds else 0.0

            p -> RunResult(exitCode = exitCode, hopSummaries = hopSummaries, startupOverheadSeconds = startupForThisPart, pureReasoningSeconds = runtimes.values.sum)
    }.toMap

    results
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
            "-Dspark.local.dir=/mnt/fast/spark-tmp,/mnt/slow/home/yelisjana/spark-tmp",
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
