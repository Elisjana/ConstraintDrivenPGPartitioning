package shinerModule

import ggd.ERRunner

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath, FileStatus}
import java.nio.charset.StandardCharsets
import java.io.{File, BufferedWriter, OutputStreamWriter, PrintWriter}
import java.nio.file.{Files, Paths}

object ShinerRunner {

  final case class Config(
      mode: String = "per_partition", // "per_partition" | "whole_dataset"
      partition: Int = 0,
      nodesFinalParquet: String,
      relsFinalParquet: String,
      outDir: String,
      shinerHome: String,
      shinerJarName: String,
      runconfigTemplatePath: String,
      constraintsJsonl: String,
      runOnlyPartition: Option[Int] = None,

      nodeIdCol: String = "id",
      nodePartCol: String = "partition",
      nodeLabelCol: Option[String] = Some("label"),
      nodePropsCol: Option[String] = Some("properties"),

      srcIdCol: String = "src",
      dstIdCol: String = "dst",
      relTypeCol: Option[String] = Some("label"),
      relPropsCol: Option[String] = Some("properties"),

      maxPartitions: Option[Int] = None,
      maxGGDsPerPartition: Option[Int] = None,

      // unused currently; keep for later
      srcPartCol: String = "partition",
      dstPartCol: String = "partition"
  )

  private def isWhole(cfg: Config): Boolean =
    cfg.mode.trim.toLowerCase match {
      case "whole_dataset" | "whole" | "all" | "dataset" => true
      case _ => false
    }

  /** Stream-write a DataFrame as a JSON array without collect(). */
  def writeJsonArrayStreaming(df: DataFrame, outFile: String, fs: FileSystem): Unit = {
    val outPath = new HadoopPath(outFile)
    if (fs.exists(outPath)) fs.delete(outPath, true)

    val os = fs.create(outPath, true)
    try {
      os.write("[\n".getBytes(StandardCharsets.UTF_8))

      val it = df.toJSON.toLocalIterator() // STREAMING
      var first = true
      while (it.hasNext) {
        val line = it.next()
        if (!first) os.write(",\n".getBytes(StandardCharsets.UTF_8))
        os.write(line.getBytes(StandardCharsets.UTF_8))
        first = false
      }

      os.write("\n]\n".getBytes(StandardCharsets.UTF_8))
    } finally {
      os.close()
    }
  }

  /** Convert a directory of NDJSON/part files to one JSON array file. */
  def writeNdjsonDirAsJsonArray(fs: FileSystem, inDir: HadoopPath, outFile: HadoopPath): Unit = {

    def isJunk(name: String): Boolean =
      name.startsWith("_") || name.endsWith(".crc") || name == "config.json"

    if (!fs.exists(inDir) || !fs.getFileStatus(inDir).isDirectory) {
      val out = fs.create(outFile, true)
      out.write("[]\n".getBytes(StandardCharsets.UTF_8))
      out.close()
      return
    }

    val stats = fs.listStatus(inDir)

    val filesHere =
      stats.filter(st => st.isFile && !isJunk(st.getPath.getName)).map(_.getPath).toSeq

    val subdirs = stats.filter(_.isDirectory).map(_.getPath).toSeq
    val filesInSubdirs =
      subdirs.flatMap { d =>
        fs.listStatus(d).filter(st => st.isFile && !isJunk(st.getPath.getName)).map(_.getPath)
      }

    val candidates = (filesHere ++ filesInSubdirs).sortBy(_.getName)

    // Prefer Spark part-* files if present, otherwise read everything we found.
    val partFiles = candidates.filter(_.getName.startsWith("part-"))
    val toRead = if (partFiles.nonEmpty) partFiles else candidates

    val out = new java.io.BufferedWriter(
      new java.io.OutputStreamWriter(fs.create(outFile, true), StandardCharsets.UTF_8)
    )
    out.write("[\n")

    var first = true
    toRead.foreach { p =>
      val in = new java.io.BufferedReader(
        new java.io.InputStreamReader(fs.open(p), StandardCharsets.UTF_8)
      )
      try {
        var line = in.readLine()
        while (line != null) {
          val s = line.trim
          if (s.nonEmpty) {
            if (!first) out.write(",\n")
            out.write(s)
            first = false
          }
          line = in.readLine()
        }
      } finally in.close()
    }

    out.write("\n]\n")
    out.close()
  }


  def writePartFilesAsJsonArray(fs: FileSystem, inDir: HadoopPath, outFile: HadoopPath): Unit = {
      val partFiles =
        if (!fs.exists(inDir)) Array.empty[HadoopPath]
        else
          fs.listStatus(inDir)
            .filter(st => st.isFile && st.getPath.getName.startsWith("part-") && !st.getPath.getName.endsWith(".crc"))
            .map(_.getPath)
            .sortBy(_.getName)

      val out = new java.io.BufferedWriter(
        new java.io.OutputStreamWriter(fs.create(outFile, true), StandardCharsets.UTF_8)
      )
      out.write("[\n")

      var first = true
      partFiles.foreach { p =>
        val in = new java.io.BufferedReader(
          new java.io.InputStreamReader(fs.open(p), StandardCharsets.UTF_8)
        )
        try {
          var line = in.readLine()
          while (line != null) {
            val s = line.trim
            if (s.nonEmpty) {
              if (!first) out.write(",\n")
              out.write(s)
              first = false
            }
            line = in.readLine()
          }
        } finally in.close()
      }

      out.write("\n]\n")
      out.close()
    }

  /** SHINER sometimes saves JSON arrays directly as data.json. Prefer copying this if present. */
  def resolveShinerDataJson(finalOutputPath: String, graphName: String, label: String, fs: FileSystem): Option[HadoopPath] = {
    val p1 = new HadoopPath(s"$finalOutputPath/$label/data.json")
    if (fs.exists(p1)) return Some(p1)

    val p2 = new HadoopPath(s"$finalOutputPath/$graphName/$label/data.json")
    if (fs.exists(p2)) return Some(p2)

    None
  }

  def extractAllLabels(
      nodesPath: String,
      relsPath: String,
      nodeLabelCol: String = "label",
      relLabelCol: String = "label"
  )(implicit spark: SparkSession): Set[String] = {

    import spark.implicits._

    val nodeLabelsDF =
      spark.read.parquet(nodesPath)
        .select(col(nodeLabelCol).cast("string").as("label"))
        .where(col("label").isNotNull && length(trim(col("label"))) > 0)

    val relLabelsDF =
      spark.read.parquet(relsPath)
        .select(col(relLabelCol).cast("string").as("label"))
        .where(col("label").isNotNull && length(trim(col("label"))) > 0)

    nodeLabelsDF.union(relLabelsDF).distinct().as[String].collect().toSet
  }

  def run(spark: SparkSession, cfg: Config): Unit = {

    implicit val s: SparkSession = spark
    val partId = cfg.partition

    // ---------- PATHS depend on mode ----------
    val (baseDir, graphDir, graphName, ggdsDir, logFile, finalOutputPath) =
      if (isWhole(cfg)) {
        val base = s"${cfg.outDir}/whole_dataset"
        (base, s"$base/graph_all", "graph_all", s"$base/ggds", s"$base/execution.log", s"$base/shiner_output")
      } else {
        val base = s"${cfg.outDir}/part=$partId"
        (base, s"$base/graph_part_$partId", s"graph_part_$partId", s"$base/ggds", s"$base/execution.log", s"$base/shiner_output")
      }

    val fs = FileSystem.get(spark.sparkContext.hadoopConfiguration)
    fs.mkdirs(new HadoopPath(graphDir))
    fs.mkdirs(new HadoopPath(ggdsDir))
    fs.mkdirs(new HadoopPath(finalOutputPath))

    println(s"[DEBUG] cfg.mode=${cfg.mode} isWhole=${isWhole(cfg)} partId=$partId")
    println(s"[DEBUG] graphDir=$graphDir")
    println(s"[DEBUG] ggdsDir=$ggdsDir")
    println(s"[DEBUG] finalOutputPath=$finalOutputPath")

    // ---------- LABELS ----------
    val allLabels: Set[String] = extractAllLabels(
      cfg.nodesFinalParquet,
      cfg.relsFinalParquet,
      "label",
      "label"
    )
    println(s"[Export] Detected ${allLabels.size} labels.")



    // ---------- READ NODES/EDGES ----------
    val propSchema = MapType(StringType, StringType)

    val nodesAll = spark.read.parquet(cfg.nodesFinalParquet)
    val edgesAll = spark.read.parquet(cfg.relsFinalParquet)




    

    val nodesP =
      if (isWhole(cfg)) nodesAll
      else nodesAll.filter(col(cfg.nodePartCol) === lit(partId))

    val edgesP =
      if (isWhole(cfg)) edgesAll
      else edgesAll.filter(col("partition") === lit(partId)) // adjust if needed

    // Shape into SHINER schema
    val nodesShiner =
      nodesP.select(
        col(cfg.nodeIdCol).cast("string").as("id"),
        col(cfg.nodeLabelCol.getOrElse("label")).cast("string").as("label"),
        from_json(col(cfg.nodePropsCol.getOrElse("properties")).cast("string"), propSchema).as("properties")
      )

    val edgesShiner =
      edgesP.select(
        concat(col(cfg.srcIdCol), lit("_"), col(cfg.dstIdCol), lit("_"), monotonically_increasing_id()).as("id"),
        col(cfg.srcIdCol).cast("string").as("fromId"),
        col(cfg.dstIdCol).cast("string").as("toId"),
        col(cfg.relTypeCol.getOrElse("label")).cast("string").as("label"),
        from_json(col(cfg.relPropsCol.getOrElse("properties")).cast("string"), propSchema).as("properties")
      )

    val nodeLabelsIn = nodesShiner.select("label").distinct().collect().map(_.getString(0)).toSet
    val edgeLabelsIn = edgesShiner.select("label").distinct().collect().map(_.getString(0)).toSet

    println(s"[CHECK] nodesP.count=${nodesP.count} edgesP.count=${edgesP.count}")
    println(s"[CHECK] nodeLabelsIn=${nodeLabelsIn.size} edgeLabelsIn=${edgeLabelsIn.size}")




    // ---------- EXPORT GRAPH DATA (INPUT to SHINER) ----------
    allLabels.foreach { l =>
      val targetFolder  = s"$graphDir/$l"
      val finalFileName = s"$targetFolder/data.json"

      val hasNodes = nodeLabelsIn.contains(l)
      val hasEdges = edgeLabelsIn.contains(l)

      fs.delete(new HadoopPath(targetFolder), true)
      fs.mkdirs(new HadoopPath(targetFolder))

      if (hasNodes || hasEdges) {
        val (sourceDF, columns) =
          if (hasNodes) (nodesShiner, Seq("id", "label", "properties"))
          else          (edgesShiner, Seq("id", "fromId", "toId", "label", "properties"))

        val base =
          sourceDF.filter(col("label") === lit(l)).select(columns.map(col): _*)

        val cleaned =
          if (hasNodes) base.dropDuplicates("id")
          else          base.dropDuplicates("fromId", "toId", "label")

        writeJsonArrayStreaming(cleaned, finalFileName, fs)
        println(s"[Export] Saved label $l -> $finalFileName")
      } else {
        val outStream = fs.create(new HadoopPath(finalFileName), true)
        outStream.write("[]\n".getBytes(StandardCharsets.UTF_8))
        outStream.close()
      }
    }

    // ---------- TRANSFORM CONSTRAINTS ----------
    val originalLines =
      scala.io.Source.fromFile(cfg.constraintsJsonl)
        .getLines()
        .filter(_.trim.nonEmpty)
        .toList

    val transformedRulesWithNames = originalLines.zipWithIndex.map { case (line, i) =>
      val ruleName = s"ggd${i + 1}"

      val transformedRule = line
        .replace("\"lhs\"", "\"sourceGP\"").replace("\"rhs\"", "\"targetGP\"")
        .replace("\"nodes\"", "\"vertices\"").replace("\"var\"", "\"variable\"")
        .replace("\"src\"", "\"fromVariable\"").replace("\"dst\"", "\"toVariable\"")
        .replace("\"sourceGP\":{", "\"sourceGP\":[{\"name\":\"" + graphName + "\",")
        .replace("},\"targetGP\":{", "}],\"sourceCons\":[],\"targetGP\":[{\"name\":\"" + graphName + "\",")
        .replace("}}", "}],\"targetCons\":[]}")

      Files.write(
        Paths.get(s"$ggdsDir/$ruleName.json"),
        transformedRule.getBytes(StandardCharsets.UTF_8)
      )

      (ruleName, transformedRule)
    }

    val ruleNamesList = transformedRulesWithNames.map(_._1)
    val transformedLines = transformedRulesWithNames.map(_._2)

    Files.write(
      Paths.get(ggdsDir, "constraints.jsonl"),
      transformedLines.mkString("\n").getBytes(StandardCharsets.UTF_8)
    )

    val ggdConfigContent = ujson.Obj(
      "path" -> s"$ggdsDir/",
      "ggds" -> "constraints.jsonl",
      "names" -> ujson.Arr(ruleNamesList.map(ujson.Str(_)): _*)
    )
    Files.write(Paths.get(ggdsDir, "config.json"), ujson.write(ggdConfigContent).getBytes(StandardCharsets.UTF_8))

    val graphConfig = ujson.Obj(
      "graphName" -> graphName,
      "graphRootDir" -> graphDir,
      "vertexLabels" -> ujson.Arr(nodeLabelsIn.toSeq.sorted.map(ujson.Str(_)): _*),
      "edgeLabels"   -> ujson.Arr(edgeLabelsIn.toSeq.sorted.map(ujson.Str(_)): _*),
      "pathLabels" -> ujson.Arr(),
      "edgeRestrictions" -> ujson.Arr(),
      "pathRestrictions" -> ujson.Arr()
    )
    Files.write(Paths.get(graphDir, "config.json"), ujson.write(graphConfig, indent = 2).getBytes(StandardCharsets.UTF_8))

    // runner config
    val ggdConfigPath = s"$ggdsDir/config.json"
    val runConfigContent =
      "{\n" +
        "  \"nodes\": \"" + graphDir + "\",\n" +
        "  \"edges\": \"" + graphDir + "\",\n" +
        "  \"constraints\": \"" + ggdConfigPath + "\",\n" +
        "  \"query\": \"CONSTRUCT (n) MATCH (n)\",\n" +
        //"  \"query\": \"CONSTRUCT (n)-[e]->(m) MATCH (n)-[e]->(m)\",\n" +
        "  \"jdbcurl\": \"none\",\n" +
        "  \"user\": \"none\",\n" +
        "  \"username\": \"none\",\n" +
        "  \"pwd\": \"none\",\n" +
        "  \"password\": \"none\",\n" +
        "  \"rawoath\": \"none\",\n" +
        "  \"rawurl\": \"none\",\n" +
        "  \"rawsave\": \"none\",\n" +
        "  \"rawpath\": \"none\",\n" +
        "  \"path\": \"none\",\n" +
        "  \"output\": \"" + finalOutputPath + "\"\n" +
        "}"

    Files.write(Paths.get(baseDir, "runconfig.json"), runConfigContent.getBytes(StandardCharsets.UTF_8))
    println(s"[Export] Wrote RUNNER config: $baseDir/runconfig.json")

    // ---------- SCRIPT (FIXED ORDER!) ----------
      val script =
          s"\\j $graphDir\n" +
          s"\\g $ggdsDir/config.json\n" +
          s"\\e\n" +
          s"\\d $graphName\n" +
          s"\\v\n" +
          s"\\a $graphName\n" +
          s"\\c $graphName,$finalOutputPath\n" +
          s"\\q\n"



    if (isWhole(cfg)) println(s"[Main] Launching sHINER for WHOLE DATASET...")
    else println(s"[Main] Launching sHINER for Partition $partId...")

    // fresh output dir for SHINER
    fs.delete(new HadoopPath(finalOutputPath), true)
    fs.mkdirs(new HadoopPath(finalOutputPath))

    val exit = runJarWithScriptCapture(cfg.shinerHome, cfg.shinerJarName, baseDir, "runconfig.json", script, logFile)
    println(s"[SHINER] exitCode=$exit")






    // ---------- CAPTURE RESULTS (copy data.json if exists; fallback to part files) ----------
    val resultsDir = s"$baseDir/reasoning_results"
    fs.mkdirs(new HadoopPath(resultsDir))
    val tmpResultFolder = s"$resultsDir/$graphName"

  
    allLabels.foreach { l =>
      val outDir  = new HadoopPath(s"$tmpResultFolder/$l")
      val outFile = new HadoopPath(s"$tmpResultFolder/$l/data.json")
      fs.delete(outDir, true)
      fs.mkdirs(outDir)

      val inDir = new HadoopPath(s"$finalOutputPath/$graphName/$l")

      writePartFilesAsJsonArray(fs, inDir, outFile)
      println(s"[Inference] $l -> ${outFile.toString} (JSON ARRAY)")
    }


    // ---------- CAPTURE RESULTS (INFERRED as JSON ARRAY) + MERGE FULL GRAPH ----------
    /*val resultsDir = s"$baseDir/reasoning_results"
    fs.mkdirs(new HadoopPath(resultsDir))
    val tmpResultFolder = s"$resultsDir/$graphName"

    // Where to store merged graph (original + inferred)
    val mergedDir = s"$baseDir/merged_graph"
    fs.mkdirs(new HadoopPath(mergedDir))
    val tmpMergedFolder = s"$mergedDir/$graphName"

    allLabels.foreach { l =>

            // ------------------ 1) INFERRED: convert SHINER part-* -> JSON array ------------------
            val outDir  = new HadoopPath(s"$tmpResultFolder/$l")
            val outFile = new HadoopPath(s"$tmpResultFolder/$l/data.json")
            fs.delete(outDir, true)
            fs.mkdirs(outDir)

            val inDir = new HadoopPath(s"$finalOutputPath/$graphName/$l")
            writePartFilesAsJsonArray(fs, inDir, outFile)
            println(s"[Inference] $l -> ${outFile.toString} (JSON ARRAY)")

            // ------------------ 2) MERGED: original + inferred (mark inferred) ------------------
            val mergedOutDir  = new HadoopPath(s"$tmpMergedFolder/$l")
            val mergedOutFile = new HadoopPath(s"$tmpMergedFolder/$l/data.json")
            fs.delete(mergedOutDir, true)
            fs.mkdirs(mergedOutDir)

            val shinerPath = new HadoopPath(s"$finalOutputPath/$graphName/$l")

            // If SHINER dir doesn't exist, just write original (still useful)
            if (!fs.exists(shinerPath)) {
              // Decide node vs edge by whether label exists in edges or nodes
              val isEdgeLabel = edgeLabelsIn.contains(l) // YOU ALREADY HAVE edgeLabelsIn earlier in your code

              if (isEdgeLabel) {
                val originalEdgesMarked = edgesP
                  .filter(col("label") === lit(l))
                  .select(
                    col("src").cast("string").as("fromId"),
                    col("dst").cast("string").as("toId"),
                    col("label").cast("string").as("label"),
                    col("properties").cast("string").as("properties")
                  )
                  .withColumn("inferred", lit(false))

                writeJsonArrayStreaming(originalEdgesMarked, mergedOutFile.toString, fs)
                println(s"[Merge] $l SHINER missing -> wrote original edges only count=${originalEdgesMarked.count()} -> ${mergedOutFile.toString}")
              } else {
                val originalNodesMarked = nodesP
                  .filter(col("label") === lit(l))
                  .select(
                    col("id").cast("string").as("id"),
                    col("label").cast("string").as("label"),
                    col("properties").cast("string").as("properties")
                  )
                  .withColumn("inferred", lit(false))

                writeJsonArrayStreaming(originalNodesMarked, mergedOutFile.toString, fs)
                println(s"[Merge] $l SHINER missing -> wrote original nodes only count=${originalNodesMarked.count()} -> ${mergedOutFile.toString}")
              }

            } else {

              val raw = spark.read.json(shinerPath.toString)
              val isEdgeOut = raw.columns.contains("fromId") && raw.columns.contains("toId")

              if (isEdgeOut) {
                // -------- EDGE CASE --------

                val originalEdgesMarked = edgesP
                  .filter(col("label") === lit(l))
                  .select(
                    col("src").cast("string").as("fromId"),
                    col("dst").cast("string").as("toId"),
                    col("label").cast("string").as("label"),
                    col("properties").cast("string").as("properties")
                  )
                  .withColumn("inferred", lit(false))

                val inferredEdgesMarked = raw
                  .select(
                    col("fromId").cast("string").as("fromId"),
                    col("toId").cast("string").as("toId"),
                    col("label").cast("string").as("label"),
                    lit("{}").as("properties") // SHINER output often has no properties
                  )
                  .withColumn("inferred", lit(true))

                // inferred edges that are NOT already in original
                val newOnly = inferredEdgesMarked
                  .join(
                    originalEdgesMarked.select("fromId","toId","label"),
                    Seq("fromId","toId","label"),
                    "left_anti"
                  )

                val fullGraph = originalEdgesMarked.unionByName(inferredEdgesMarked, allowMissingColumns = true)

                // Dedup (keep both inferred=false and inferred=true as separate if you want)
                // If you want to dedup ignoring inferred flag, remove "inferred" from key
                val fullDedup = fullGraph.dropDuplicates("fromId", "toId", "label", "inferred")

                writeJsonArrayStreaming(fullDedup, mergedOutFile.toString, fs)

                val origCnt = originalEdgesMarked.count()
                val infCnt  = inferredEdgesMarked.count()
                val newCnt  = newOnly.count()
                val fullCnt = fullDedup.count()

                println(s"[Merge] EDGE $l original=$origCnt inferred=$infCnt newOnly=$newCnt full=$fullCnt -> ${mergedOutFile.toString}")

              } else {
                // -------- NODE CASE --------

                val originalNodesMarked = nodesP
                  .filter(col("label") === lit(l))
                  .select(
                    col("id").cast("string").as("id"),
                    col("label").cast("string").as("label"),
                    col("properties").cast("string").as("properties")
                  )
                  .withColumn("inferred", lit(false))

                val inferredNodesMarked = raw
                  .select(
                    col("id").cast("string").as("id"),
                    col("label").cast("string").as("label"),
                    lit("{}").as("properties")
                  )
                  .withColumn("inferred", lit(true))

                val newOnly = inferredNodesMarked
                  .join(
                    originalNodesMarked.select("id","label"),
                    Seq("id","label"),
                    "left_anti"
                  )

                val fullGraph = originalNodesMarked.unionByName(inferredNodesMarked, allowMissingColumns = true)
                val fullDedup = fullGraph.dropDuplicates("id", "label", "inferred")

                writeJsonArrayStreaming(fullDedup, mergedOutFile.toString, fs)

                val origCnt = originalNodesMarked.count()
                val infCnt  = inferredNodesMarked.count()
                val newCnt  = newOnly.count()
                val fullCnt = fullDedup.count()

                println(s"[Merge] NODE $l original=$origCnt inferred=$infCnt newOnly=$newCnt full=$fullCnt -> ${mergedOutFile.toString}")
              }
            }
    }

*/


  }

  /** Runs SHINER jar and feeds it the script; captures stdout to log. */
  def runJarWithScriptCapture(
      home: String,
      jar: String,
      configDir: String,
      configFileName: String,
      script: String,
      logPath: String
  ): Int = {

    val fullJarPath = Paths.get(home, jar).toAbsolutePath.toString
    val process = new ProcessBuilder("java", "-jar", fullJarPath, configFileName)
      .directory(new File(configDir))
      .redirectErrorStream(true)
      .start()

    val out = new BufferedWriter(new OutputStreamWriter(process.getOutputStream))
    val logWriter = new PrintWriter(new File(logPath))

    try {
      script.split("\n").foreach { line =>
          if (process.isAlive) {
            out.write(line)
            out.newLine()
            out.flush()

            // longer wait after heavy commands
            val t =
              if (line.trim == "\\e") 2000
              else if (line.trim.startsWith("\\c")) 1000
              else 200

            Thread.sleep(t)
          }
        }

    } finally { out.close() }

    val scanner = new java.util.Scanner(process.getInputStream)
    while (scanner.hasNextLine) { logWriter.println(scanner.nextLine()) }

    scanner.close()
    logWriter.close()

    val exitCode = process.waitFor()
    exitCode
  }
}