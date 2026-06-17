package shinerModule

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import java.nio.charset.StandardCharsets
import java.io.{File, BufferedWriter, OutputStreamWriter, PrintWriter}

object ShinerRunner {

  private case class EdgeRestr(connLabel: String, srcLabel: String, dstLabel: String)

  /**
   * Parses the original constraints JSONL to collect every node label, edge label,
   * and edge restriction referenced in any GGD (both LHS and RHS).
   *
   * This is needed because some edge types (e.g. WORK_AT, HAS_INTEREST) only appear
   * in the GGDs and are absent from the current parquet data.  sHINER throws a
   * DisjunctLabelsException for any label that is not declared in the graph config,
   * which prevents ALL inference from running.
   */
  private def extractLabelsAndRestrictionsFromConstraints(
      constraintsJsonl: String
  ): (Set[String], Set[String], Set[EdgeRestr]) = {
    val objectPattern = """\{[^{}]*\}""".r
    val labelPat      = """"label"\s*:\s*"([^"]+)"""".r
    val varPat        = """"(?:var|variable)"\s*:\s*"([^"]+)"""".r
    val srcPat        = """"(?:src|fromVariable)"\s*:\s*"([^"]+)"""".r
    val dstPat        = """"(?:dst|toVariable)"\s*:\s*"([^"]+)"""".r
    val edgeKeys      = Seq("\"src\"", "\"dst\"", "\"fromVariable\"", "\"toVariable\"")

    var nodeLabels   = Set.empty[String]
    var edgeLabels   = Set.empty[String]
    var restrictions = Set.empty[EdgeRestr]

    val source = scala.io.Source.fromFile(constraintsJsonl)
    try {
      source.getLines().filter(_.trim.nonEmpty).foreach { line =>
        val allObjs = objectPattern.findAllIn(line).toList

        // Pass 1: build variable -> label map from node objects only
        val varToLabel = collection.mutable.Map.empty[String, String]
        allObjs.foreach { obj =>
          if (!edgeKeys.exists(obj.contains)) {
            for {
              v <- varPat.findFirstMatchIn(obj).map(_.group(1))
              l <- labelPat.findFirstMatchIn(obj).map(_.group(1))
            } varToLabel(v) = l
          }
        }

        // Pass 2: extract labels and edge restrictions
        allObjs.foreach { obj =>
          labelPat.findFirstMatchIn(obj).foreach { m =>
            val label = m.group(1)
            if (edgeKeys.exists(obj.contains)) {
              edgeLabels += label
              for {
                sv <- srcPat.findFirstMatchIn(obj).map(_.group(1))
                dv <- dstPat.findFirstMatchIn(obj).map(_.group(1))
                sl <- varToLabel.get(sv)
                dl <- varToLabel.get(dv)
              } restrictions += EdgeRestr(label, sl, dl)
            } else {
              nodeLabels += label
            }
          }
        }
      }
    } finally source.close()

    (nodeLabels, edgeLabels, restrictions)
  }

  private def writeEmptyJsonArray(outFile: String, fs: org.apache.hadoop.fs.FileSystem): Unit = {
    val outPath = new org.apache.hadoop.fs.Path(outFile)
    if (fs.exists(outPath)) fs.delete(outPath, false)
    val os = fs.create(outPath, true)
    try { os.write("[]\n".getBytes(StandardCharsets.UTF_8)) } finally { os.close() }
  }

  final case class Config(
      mode: String = "",
      partition: Int = -1,
      nodesFinalParquet: String,
      relsFinalParquet: String,
      outDir: String,
      shinerHome: String,
      shinerJarName: String,
      constraintsJsonl: String,
      nodeIdCol: String = "id",
      nodePartCol: String = "partition",
      nodeLabelCol: Option[String] = Some("label"),
      nodePropsCol: Option[String] = Some("properties"),
      srcIdCol: String = "src",
      dstIdCol: String = "dst",
      relTypeCol: Option[String] = Some("label"),
      relPropsCol: Option[String] = Some("properties"),
      // Edge types whose fromId/toId are stored reversed in the parquet vs LDBC standard
      edgeTypesToReverse: Set[String] = Set("HAS_CREATOR"),
      // Max GGDs per sHINER invocation — limits peak memory per batch
      ggdBatchSize: Int = 50
  )

 
  def writeLocalFile(path: String, content: String): Unit = {
    val writer = new PrintWriter(new File(path))
    try { writer.write(content) } finally { writer.close() }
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

  def run(spark: SparkSession, cfg: Config): Int = {
    implicit val s: SparkSession = spark
    import spark.implicits._
    val fs = FileSystem.get(spark.sparkContext.hadoopConfiguration)


    val isWholeDataset = cfg.mode.toLowerCase == "whole_dataset"
    val subDirName = if (isWholeDataset) "whole_graph" else s"part=${cfg.partition}"
    
    val baseDir = s"${cfg.outDir}/$subDirName"
    val graphName = if (isWholeDataset) "full_graph" else s"graph_part_${cfg.partition}"
    
    val gPath = s"$baseDir/$graphName" 
    val ggdFolder = s"$baseDir/ggds"
    val finalOutputPath = s"$baseDir/shiner_output"
    val logFile = s"$baseDir/execution.log"

    Seq(gPath, ggdFolder, finalOutputPath).foreach(p => fs.mkdirs(new HadoopPath(p)))

    // FIX: read only the partition slice upfront — avoids full-table scans for each partition
    val (nodesFiltered, relsFiltered) = if (isWholeDataset) {
      println(s"--- MODE: WHOLE DATASET ---")
      (
        spark.read.format("parquet").load(cfg.nodesFinalParquet),
        spark.read.format("parquet").load(cfg.relsFinalParquet)
      )
    } else {
      println(s"--- MODE: PER PARTITION (${cfg.partition}) ---")
      (
        spark.read.format("parquet").load(cfg.nodesFinalParquet)
          .filter(col(cfg.nodePartCol) === lit(cfg.partition)),
        spark.read.format("parquet").load(cfg.relsFinalParquet)
          .filter(col(cfg.nodePartCol) === lit(cfg.partition))
      )
    }

    val nodesCount = nodesFiltered.count()
    val relsCount  = relsFiltered.count()
    println(s"Nodes to process: $nodesCount")
    println(s"Edges to process: $relsCount")

    // FIX: read distinct labels from filtered partition data — not the full parquet
    val allNodeLabels = nodesFiltered.select(col("label")).distinct().as[String].collect().toList
    val allEdgeLabels = relsFiltered.select(col("label")).distinct().as[String].collect().toList

    // FIX: extract edge labels actually present in THIS partition (used for GGD pre-filtering)
    val availableEdgeTypes: Set[String] = allEdgeLabels.toSet

    // Extend schema with labels referenced in GGDs but absent from parquet data.
    // Without this, sHINER throws DisjunctLabelsException and produces zero inferences.
    val (ggdNodeLabels, ggdEdgeLabels, ggdRestrictions) =
      extractLabelsAndRestrictionsFromConstraints(cfg.constraintsJsonl)

    val effectiveNodeLabels = (allNodeLabels.toSet ++ ggdNodeLabels).toList
    val effectiveEdgeLabels = (allEdgeLabels.toSet ++ ggdEdgeLabels).toList
    val newEdgeLabels       = ggdEdgeLabels -- allEdgeLabels.toSet
    val newNodeLabels       = ggdNodeLabels -- allNodeLabels.toSet

    if (newEdgeLabels.nonEmpty)
      println(s"[INFO] Adding GGD-only edge labels to schema: ${newEdgeLabels.mkString(", ")}")
    if (newNodeLabels.nonEmpty)
      println(s"[INFO] Adding GGD-only node labels to schema: ${newNodeLabels.mkString(", ")}")

    val propSchema = MapType(StringType, StringType)

    val nShiner = nodesFiltered.select(
        col("id"),
        col("label"),
        from_json(col("properties"), propSchema).as("properties")
      )

    // FIX: some edge types are stored in reversed direction in the parquet
    // (e.g. HAS_CREATOR is stored as Person→Comment but LDBC/GGDs expect Comment→Person).
    // Swap fromId/toId for those types so sHINER sees the correct direction.
    val edgesToReverse: Set[String] = cfg.edgeTypesToReverse

    val eShiner = relsFiltered.select(
        col("id"),
        when(col("label").isin(edgesToReverse.toSeq: _*), col("toId")).otherwise(col("fromId")).as("fromId"),
        when(col("label").isin(edgesToReverse.toSeq: _*), col("fromId")).otherwise(col("toId")).as("toId"),
        col("label"),
        from_json(col("properties"), propSchema).as("properties")
      )

    // FIX: GGD pre-filtering — skip GGDs whose LHS requires edge types OR node labels
    // entirely absent from this partition.  This eliminates sHINER for partitions that
    // can never match any GGD and dramatically reduces GGD count for others.
    val availableNodeTypes: Set[String] = allNodeLabels.toSet

    val objPat   = """\{[^{}]*\}""".r
    val lblPat   = """"label"\s*:\s*"([^"]+)"""".r
    val edgeKeys = Seq("\"src\"", "\"dst\"")

    def lhsPart(line: String): String = {
      val idx = line.indexOf("\"rhs\"")
      if (idx > 0) line.substring(0, idx) else line
    }

    def lhsEdgeLabelsOf(line: String): Set[String] =
      objPat.findAllIn(lhsPart(line)).toList
        .filter(obj => edgeKeys.exists(obj.contains))
        .flatMap(obj => lblPat.findFirstMatchIn(obj).map(_.group(1)))
        .toSet

    // Node labels on the LHS (objects without src/dst keys = node objects)
    def lhsNodeLabelsOf(line: String): Set[String] =
      objPat.findAllIn(lhsPart(line)).toList
        .filter(obj => !edgeKeys.exists(obj.contains))
        .flatMap(obj => lblPat.findFirstMatchIn(obj).map(_.group(1)))
        .toSet

    val allRules = scala.io.Source.fromFile(cfg.constraintsJsonl).getLines()
      .filter(_.trim.nonEmpty).toList

    // Keep a GGD only if:
    //   (a) at least one LHS edge type is present in this partition, AND
    //   (b) ALL LHS node labels are present in this partition
    val applicableRules = if (availableEdgeTypes.isEmpty) {
      println(s"[INFO] No edges in $subDirName — skipping all ${allRules.size} GGDs")
      List.empty[String]
    } else {
      allRules.filter { line =>
        val lhsEdges = lhsEdgeLabelsOf(line)
        val lhsNodes = lhsNodeLabelsOf(line)
        val edgeOk = lhsEdges.isEmpty || lhsEdges.exists(availableEdgeTypes.contains)
        val nodeOk = lhsNodes.isEmpty || lhsNodes.forall(availableNodeTypes.contains)
        edgeOk && nodeOk
      }
    }

    println(s"[INFO] GGDs applicable to $subDirName: ${applicableRules.size} / ${allRules.size} " +
            s"(edges: ${availableEdgeTypes.mkString(",")}, nodes: ${availableNodeTypes.mkString(",")})")

    // Helper: write original partition data to output (used when skipping sHINER)
    def writeOriginalToOutput(): Unit = {
      (effectiveNodeLabels ++ effectiveEdgeLabels).distinct.foreach { l =>
        val outDir  = s"$finalOutputPath/$l"
        val outFile = s"$outDir/data.json"
        fs.mkdirs(new HadoopPath(outDir))
        if (effectiveEdgeLabels.contains(l))
          writeJsonArrayStreaming(
            eShiner.filter(col("label") === lit(l)).select("fromId", "id", "label", "toId", "properties"),
            outFile, fs)
        else
          writeJsonArrayStreaming(
            nShiner.filter(col("label") === lit(l)).select("id", "label", "properties"),
            outFile, fs)
      }
    }

    // FIX: skip sHINER entirely when no GGDs are applicable — saves ~200s+ per partition
    if (applicableRules.isEmpty) {
      println(s"[INFO] No applicable GGDs for $subDirName — writing original data, skipping sHINER")
      writeOriginalToOutput()
      println(s"Finished processing for $subDirName")
      return 0
    }

    effectiveNodeLabels.foreach { l =>
      val labelPath = s"$gPath/$l"
      fs.mkdirs(new HadoopPath(labelPath))
      if (newNodeLabels.contains(l)) writeEmptyJsonArray(s"$labelPath/data.json", fs)
      else writeJsonArrayStreaming(nShiner.filter(col("label") === lit(l)), s"$labelPath/data.json", fs)
    }

    effectiveEdgeLabels.foreach { l =>
      val labelPath = s"$gPath/$l"
      fs.mkdirs(new HadoopPath(labelPath))
      if (newEdgeLabels.contains(l)) writeEmptyJsonArray(s"$labelPath/data.json", fs)
      else writeJsonArrayStreaming(eShiner.filter(col("label") === lit(l)), s"$labelPath/data.json", fs)
    }

    // FIX: build edge restrictions from partition-local data — avoids expensive full-table join
    import scala.collection.JavaConverters._
    val edgeRestrosFromData = eShiner.as("r")
      .join(nShiner.as("s"), col("r.fromId") === col("s.id"))
      .join(nShiner.as("d"), col("r.toId") === col("d.id"))
      .select(col("r.label"), col("s.label").as("srcLabel"), col("d.label").as("dstLabel"))
      .distinct()
      .toLocalIterator().asScala
      .map { row =>
        s"""{"connLabel": "${row.getString(0)}", "sourceLabel": "${row.getString(1)}", "destinationLabel": "${row.getString(2)}"}"""
      }.toList

    // Add restrictions for GGD-only edge labels so sHINER knows their endpoint types
    val extraEdgeRestrictions = ggdRestrictions
      .filter(r => newEdgeLabels.contains(r.connLabel))
      .map(r => s"""{"connLabel": "${r.connLabel}", "sourceLabel": "${r.srcLabel}", "destinationLabel": "${r.dstLabel}"}""")
      .toList

    val edgeRestrosList = (edgeRestrosFromData ++ extraEdgeRestrictions).mkString(", ")

    // GGD BATCHING: split all applicable GGDs into small batches so each sHINER
    // invocation processes fewer GGDs → much lower peak memory → no OOM.
    // Batch size is configurable; 50 GGDs per batch is safe for large partitions.
    val batchSize = cfg.ggdBatchSize

    val vLabelsJson = effectiveNodeLabels.map(l => s""""$l"""").mkString(", ")
    val eLabelsJson = effectiveEdgeLabels.map(l => s""""$l"""").mkString(", ")
    val absGPath    = new File(gPath).getAbsolutePath
    val absBaseDir  = new File(baseDir).getAbsolutePath

    // Write graph config once (shared across all batches)
    writeLocalFile(s"$gPath/config.json",
      s"""{ "graphName": "$graphName", "graphRootDir": "$absGPath", "vertexLabels": [$vLabelsJson], "edgeLabels": [$eLabelsJson], "pathLabels": [], "edgeRestrictions": [$edgeRestrosList], "pathRestrictions": [] }""")

    def transformGgd(line: String, name: String): String = line
      .replace("\"lhs\"", "\"sourceGP\"").replace("\"rhs\"", "\"targetGP\"")
      .replace("\"nodes\"", "\"vertices\"").replace("\"var\"", "\"variable\"")
      .replace("\"src\"", "\"fromVariable\"").replace("\"dst\"", "\"toVariable\"")
      .replace("\"sourceGP\":{", s"""\"sourceGP\":[{\"name\":\"$graphName\",""")
      .replace("},\"targetGP\":{", s"""}],\"sourceCons\":[],\"targetGP\":[{\"name\":\"$graphName\",""")
      .replace("}}", "}],\"targetCons\":[]}")

    val batches = applicableRules.grouped(batchSize).toList
    println(s"[INFO] GGD batching: ${applicableRules.size} GGDs → ${batches.size} batch(es) of ≤$batchSize each")

    var aggregatedExitCode = 0
    val batchOutputPaths = batches.zipWithIndex.map { case (batchRules, batchIdx) =>
      val batchGgdDir    = s"$ggdFolder/batch_$batchIdx"
      val batchOutPath   = s"$finalOutputPath/batch_$batchIdx"
      val batchRunConfig = s"$baseDir/runconfig_batch_$batchIdx.json"
      val batchLogFile   = s"$baseDir/execution_batch_$batchIdx.log"

      new java.io.File(batchGgdDir).mkdirs()

      val batchNames = batchRules.zipWithIndex.map { case (line, i) =>
        val name = s"ggd_b${batchIdx}_${i + 1}"
        writeLocalFile(s"$batchGgdDir/$name.json", transformGgd(line, name))
        s""""$name""""
      }

      writeLocalFile(s"$batchGgdDir/config.json",
        s"""{"path":"$batchGgdDir/", "names":[${batchNames.mkString(", ")}]}""")

      writeLocalFile(batchRunConfig,
        s"""{ "query": "spark", "database": "$absBaseDir/", "ggds": "$batchGgdDir/config.json", "rawoath": "none", "rawurl": "none", "rawsave": "none", "rawpath": "none", "jdbcurl": "none", "username": "none", "pwd": "none" }""")

      val batchScript = s"\\j $gPath\n\\g $batchGgdDir/config.json\n\\e\n\\v\n\\c $graphName,$batchOutPath\n\\q\n"

      println(s"[BATCH $batchIdx/${batches.size - 1}] Running ${batchRules.size} GGDs...")
      val exitCode = runJarWithScriptCapture(cfg.shinerHome, cfg.shinerJarName, baseDir,
        s"runconfig_batch_$batchIdx.json", batchScript, batchLogFile)

      if (exitCode != 0) {
        println(s"[WARN] Batch $batchIdx exited with code $exitCode — inference for this batch may be incomplete")
        aggregatedExitCode = exitCode
      } else {
        println(s"[BATCH $batchIdx/${batches.size - 1}] Done ✓")
      }

      batchOutPath
    }

    val shinerExitCode = aggregatedExitCode

  
  // 9. Output Consolidation & Deduplication
    println("--- Starting Output Consolidation & Deduplication ---")
    val emptyMap = typedLit(Map.empty[String, String])

    (effectiveNodeLabels ++ effectiveEdgeLabels).distinct.foreach { l =>
      val labelDir = s"$finalOutputPath/$l"
      val tempInferredPath = new HadoopPath(s"$finalOutputPath/$graphName/$l")
      val finalDataPath = new HadoopPath(s"$labelDir/data.json")

      fs.mkdirs(new HadoopPath(labelDir))

      // Collect inferred facts from ALL batches for this label, then union
      val batchInferredDfs = batchOutputPaths.flatMap { batchOut =>
        val p = new HadoopPath(s"$batchOut/$graphName/$l")
        if (fs.exists(p)) Some(spark.read.json(p.toString)) else None
      }
      val batchUnionedOpt: Option[org.apache.spark.sql.DataFrame] =
        if (batchInferredDfs.isEmpty) None
        else Some(batchInferredDfs.reduce(_ union _))

      // Use the same consolidation path for compatibility
      if (batchUnionedOpt.isDefined || fs.exists(tempInferredPath)) {
        val rawInferred = batchUnionedOpt.getOrElse(spark.read.json(tempInferredPath.toString))

        if (!rawInferred.isEmpty) {
           val inferredDF = rawInferred.withColumn("label", lit(l))

           if (effectiveEdgeLabels.contains(l)) {

             // --- EDGE PROCESSING ---
                val originalDF = eShiner.filter(col("label") === lit(l))

                val inferredBase = inferredDF.withColumn("label", lit(l))

                val inferredWithId = if (inferredBase.columns.contains("id")) {
                  inferredBase.withColumn("id", col("id").cast("string")) 
                } else {
                  inferredBase.withColumn("id", lit(null).cast("string"))
                }

                val inferredEdgeFixed = inferredWithId.select(
                  col("fromId").cast("long"),
                  col("id"), 
                  col("label"),
                  col("toId").cast("long")
                )

                val originalEdgeFixed = originalDF.select(
                  col("fromId").cast("long"),
                  col("id").cast("string").as("id"),
                  col("label"),
                  col("toId").cast("long")
                )

                val deduplicatedDF = inferredEdgeFixed
                  .union(originalEdgeFixed)
                  .dropDuplicates("fromId", "toId", "label")
                  .join(
                    originalDF.select(col("id").cast("string").as("id"), col("properties")),
                    Seq("id"),
                    "left"
                  )
                  .withColumn("properties", coalesce(col("properties"), emptyMap))

                writeJsonArrayStreaming(deduplicatedDF, finalDataPath.toString, fs)

           } else {
             // --- NODE PROCESSING ---
              val originalDF = nShiner.filter(col("label") === lit(l))
              val inferredNodeBase = inferredDF.withColumn("label", lit(l))
              val inferredNodeWithId = if (inferredNodeBase.columns.contains("id")) {
                inferredNodeBase.withColumn("id", col("id").cast("string"))
              } else {
                inferredNodeBase.withColumn("id", lit(null).cast("string"))
              }

              val inferredNodeFixed = inferredNodeWithId.select(
                col("id"), 
                col("label")
              )

              val originalNodeFixed = originalDF.select(
                col("id").cast("string").as("id"),
                col("label")
              )

              val deduplicatedDF = inferredNodeFixed
                .union(originalNodeFixed)
                .dropDuplicates("id")
                .join(
                  originalDF.select(col("id").cast("string").as("id"), col("properties")),
                  Seq("id"),
                  "left"
                )
                .withColumn("properties", coalesce(col("properties"), emptyMap))

              writeJsonArrayStreaming(deduplicatedDF, finalDataPath.toString, fs)

           }
        } else {
           writeOriginalOnly(l, finalDataPath.toString)
        }
      } else {
        writeOriginalOnly(l, finalDataPath.toString)
      }
    }

    def writeOriginalOnly(label: String, path: String): Unit = {
      val originalOnly = if (effectiveEdgeLabels.contains(label)) {
        eShiner.filter(col("label") === lit(label)).select("fromId", "id", "label", "toId", "properties")
      } else {
        nShiner.filter(col("label") === lit(label)).select("id", "label", "properties")
      }
      writeJsonArrayStreaming(originalOnly, path, fs)
    }

    try { fs.delete(new HadoopPath(s"$finalOutputPath/$graphName"), true) } catch { case _: Exception => }
    println(s"Finished processing for $subDirName")

    shinerExitCode
  }


  def runJarWithScriptCapture(home: String, jar: String, configDir: String, configFile: String, script: String, logPath: String): Int = {
      val jarPath = new File(home, jar).getAbsolutePath
      val pb = new ProcessBuilder(
        "java", "-Xmx175G",
        "-XX:+UseG1GC",
        "-XX:MaxGCPauseMillis=500",
        "-XX:G1HeapRegionSize=32m",
        "-XX:InitiatingHeapOccupancyPercent=35",
        "-Dspark.sql.shuffle.partitions=32",
        "-Dspark.memory.fraction=0.95",
        "-Dspark.memory.storageFraction=0.75",
        "-Dspark.local.dir=/mnt/fast/spark-tmp",
        "-Dspark.executor.heartbeatInterval=300s",
        "-Dspark.network.timeout=7200s",
        "-Dspark.executor.heartbeat.timeout=7200s",
        "-Dspark.rdd.compress=true",
        "-Dspark.cleaner.periodicGC.interval=30s",
        "-Dspark.cleaner.referenceTracking.blocking=true",
        "-Dspark.shuffle.compress=true",
        "-Dspark.shuffle.spill.compress=true",
        "-jar", jarPath, configFile)
        .directory(new File(configDir))
        .redirectErrorStream(true)
      
      val process = pb.start()
      val logWriter = new PrintWriter(new File(logPath))

      val logThread = new Thread(new Runnable {
        def run(): Unit = {
          val reader = new java.io.BufferedReader(new java.io.InputStreamReader(process.getInputStream))
          var line: String = null
          while ({ line = reader.readLine(); line != null }) {
            println(s"[sHINER] $line")
            logWriter.println(line)
            logWriter.flush()
          }
        }
      })
      logThread.start()

      val out = new BufferedWriter(new OutputStreamWriter(process.getOutputStream))
      try {
        script.split("\n").foreach { line =>
          if (process.isAlive) {
            out.write(line)
            out.newLine()
            out.flush()
            Thread.sleep(500) 
          }
        }
      } catch { case e: Exception => println(s"Command Error: ${e.getMessage}") } finally { out.close() }

      val exitCode = process.waitFor()
      logThread.join()
      logWriter.close()
      exitCode
    }
}