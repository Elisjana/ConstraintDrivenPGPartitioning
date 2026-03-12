package shinerModule

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import java.nio.charset.StandardCharsets
import java.io.{File, BufferedWriter, OutputStreamWriter, PrintWriter}
import java.nio.file.{Files, Paths}

object ShinerRunner {

  final case class Config(
      mode: String = "per_partition",
      partition: Int = 0,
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
      relPropsCol: Option[String] = Some("properties")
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

  def writePartFilesAsJsonArray(fs: FileSystem, inDir: HadoopPath, outFile: HadoopPath): Unit = {
    if (!fs.exists(inDir)) {
      val out = fs.create(outFile, true); out.write("[]\n".getBytes(StandardCharsets.UTF_8)); out.close()
      return
    }
    val partFiles = fs.listStatus(inDir).filter(st => st.isFile && st.getPath.getName.startsWith("part-")).map(_.getPath).sortBy(_.getName)
    val out = new BufferedWriter(new OutputStreamWriter(fs.create(outFile, true), StandardCharsets.UTF_8))
    out.write("[\n")
    var first = true
    partFiles.foreach { p =>
      val in = new java.io.BufferedReader(new java.io.InputStreamReader(fs.open(p), StandardCharsets.UTF_8))
      try {
        var line = in.readLine()
        while (line != null) {
          if (line.trim.nonEmpty) {
            if (!first) out.write(",\n")
            out.write(line.trim); first = false
          }
          line = in.readLine()
        }
      } finally in.close()
    }
    out.write("\n]\n"); out.close()
  }

  def run(spark: SparkSession, cfg: Config): Unit = {
    implicit val s: SparkSession = spark
    import spark.implicits._
    val fs = FileSystem.get(spark.sparkContext.hadoopConfiguration)
    val partId = cfg.partition

    val baseDir = s"${cfg.outDir}/part=$partId"
    val graphName = s"graph_part_$partId"
    val gPath = s"$baseDir/$graphName" 
    val ggdFolder = s"$baseDir/ggds"
    val finalOutputPath = s"$baseDir/shiner_output"
    val logFile = s"$baseDir/execution.log"

    Seq(gPath, ggdFolder, finalOutputPath).foreach(p => fs.mkdirs(new HadoopPath(p)))


    // 1. GLOBAL Label Extraction (Crucial for sHINER Schema)
    val nodesFull = spark.read.parquet(cfg.nodesFinalParquet)
    val relsFull = spark.read.parquet(cfg.relsFinalParquet)


    // === ADD THIS DATA VOLUME CHECK HERE ===
    val nodesCount = nodesFull.count()
    val relsCount = relsFull.count()
    
    println(s"--- DATA VOLUME CHECK for Partition $partId ---")
    println(s"Reading Nodes from: ${cfg.nodesFinalParquet}")
    println(s"Total Nodes Loaded: $nodesCount")
    println(s"Total Edges Loaded: $relsCount")
    
    // Safety check: If the count is the same across all partitions, you are loading the FULL graph.
    if (nodesCount > 1000000) { // Adjust this threshold based on your total dataset size
        println("WARNING: You are likely loading the FULL graph, not just one partition!")
    }
    // ========================================


    
    // Get ALL possible labels across the whole dataset
    val allNodeLabels = nodesFull.select(col("label")).distinct().as[String].collect().toList
    val allEdgeLabels = relsFull.select(col("label")).distinct().as[String].collect().toList

    // Filter data for this specific partition
    //val nodesFiltered = nodesFull.filter(col(cfg.nodePartCol) === lit(partId))
    //val relsFiltered = relsFull.filter(col(cfg.nodePartCol) === lit(partId))

    val nodesFiltered = nodesFull // This is already part-specific data
    val relsFiltered = relsFull   // This is already part-specific data

    val propSchema = MapType(StringType, StringType)
    
    // Vertex schema: 3 columns (Fixes the "Wrong Entity Type" error)
    val nShiner = nodesFiltered.select(
        col("id"),
        col("label"),
        from_json(col("properties"), propSchema).as("properties")
      )

    // Edge schema: 5 columns
    val eShiner = relsFiltered.select(
        col("id"),
        col("fromId"),
        col("toId"),
        col("label"),
        // If properties is already a string in your Parquet, just select it.
        // If it needs to be parsed into a Map for sHINER's internal logic:
        from_json(col("properties"), propSchema).as("properties")
      )


    // === ADD THE DIAGNOSTIC BLOCK HERE (START) ===
    println(s"--- Diagnostic for Partition $partId ---")
    val partitionNodes = nodesFiltered.groupBy("label").count()
    val partitionEdges = relsFiltered.groupBy("label").count()

    /*println("Nodes in this partition:")
    partitionNodes.show()

    println("Edges in this partition:")
    partitionEdges.show()*/

    val currentLabels = nodesFiltered.select("label").distinct().as[String].collect().toSet
    if (!currentLabels.contains("Post")) {
      println(s"WARNING: Label 'Post' is MISSING from partition $partId data.")
    }
    // === ADD THE DIAGNOSTIC BLOCK HERE (END) ===




    // FORCE creation of all Vertex folders, even if empty (Fixes "Forum" missing error)
    allNodeLabels.foreach { l => 
      val labelPath = s"$gPath/$l"
      fs.mkdirs(new HadoopPath(labelPath))
      writeJsonArrayStreaming(nShiner.filter(col("label") === lit(l)), s"$labelPath/data.json", fs) 
    }

    // FORCE creation of all Edge folders
    allEdgeLabels.foreach { l => 
      val labelPath = s"$gPath/$l"
      fs.mkdirs(new HadoopPath(labelPath))
      writeJsonArrayStreaming(eShiner.filter(col("label") === lit(l)), s"$labelPath/data.json", fs) 
    }

    // 2. Extract Edge Restrictions
    import scala.collection.JavaConverters._
    val edgeRestrosList = relsFull.as("r")
      .join(nodesFull.as("s"), col("r.fromId") === col("s.id"))
      .join(nodesFull.as("d"), col("r.toId") === col("d.id"))
      .select(col("r.label"), col("s.label"), col("d.label"))
      .distinct()
      .toLocalIterator() // Returns a Java Iterator
      .asScala           // Requires JavaConverters import to work
      .map { row =>
        s"""{"connLabel": "${row.getString(0)}", "sourceLabel": "${row.getString(1)}", "destinationLabel": "${row.getString(2)}"}"""
      }.mkString(", ")


    // 3. GGD Transformation (Fixed Braces)
    val rules = scala.io.Source.fromFile(cfg.constraintsJsonl).getLines().filter(_.trim.nonEmpty).toList
    val (transformedLines, ruleNames) = rules.zipWithIndex.map { case (line, i) =>
      val name = s"ggd${i + 1}"
      val transformed = line
        .replace("\"lhs\"", "\"sourceGP\"").replace("\"rhs\"", "\"targetGP\"")
        .replace("\"nodes\"", "\"vertices\"").replace("\"var\"", "\"variable\"")
        .replace("\"src\"", "\"fromVariable\"").replace("\"dst\"", "\"toVariable\"")
        .replace("\"sourceGP\":{", s"""\"sourceGP\":[{\"name\":\"$graphName\",""")
        .replace("},\"targetGP\":{", s"""}],\"sourceCons\":[],\"targetGP\":[{\"name\":\"$graphName\",""")
        .replace("}}", "}],\"targetCons\":[]}")
      writeLocalFile(s"$ggdFolder/$name.json", transformed)
      (transformed, s""""$name"""")
    }.unzip

    // 4. Config Generation
    val vLabelsJson = allNodeLabels.map(l => s""""$l"""").mkString(", ")
    val eLabelsJson = allEdgeLabels.map(l => s""""$l"""").mkString(", ")
    val absGPath = new File(gPath).getAbsolutePath
    val absBaseDir = new File(baseDir).getAbsolutePath

    writeLocalFile(s"$gPath/config.json", s"""{ "graphName": "$graphName", "graphRootDir": "$absGPath", "vertexLabels": [$vLabelsJson], "edgeLabels": [$eLabelsJson], "pathLabels": [], "edgeRestrictions": [$edgeRestrosList], "pathRestrictions": [] }""")
    writeLocalFile(s"$ggdFolder/config.json", s"""{"path":"$ggdFolder/", "names":[${ruleNames.mkString(", ")}]}""")
    writeLocalFile(s"$baseDir/runconfig.json", s"""{ "query": "spark", "database": "$absBaseDir/", "ggds": "$ggdFolder/config.json", "rawoath": "none", "rawurl": "none", "rawsave": "none", "rawpath": "none", "jdbcurl": "none", "username": "none", "pwd": "none" }""")

    // 5. Launch
    val script = s"\\j $gPath\n\\g $ggdFolder/config.json\n\\e\n\\v\n\\c $graphName,$finalOutputPath\n\\q\n"
    runJarWithScriptCapture(cfg.shinerHome, cfg.shinerJarName, baseDir, "runconfig.json", script, logFile)



  // 6. Output Consolidation & Deduplication
    println("--- Starting Output Consolidation & Deduplication ---")
    (allNodeLabels ++ allEdgeLabels).distinct.foreach { l =>
      val labelDir = s"$finalOutputPath/$l"
      val tempInferredPath = new HadoopPath(s"$finalOutputPath/$graphName/$l")
      val finalDataPath = new HadoopPath(s"$labelDir/data.json")
      
      fs.mkdirs(new HadoopPath(labelDir))

      if (fs.exists(tempInferredPath)) {
        // A. Load new data from sHINER
        var inferredDF = spark.read.json(tempInferredPath.toString)
        
        // B. FIX: Force the label column (Since sHINER folder name is the label)
        inferredDF = inferredDF.withColumn("label", lit(l))

        if (allEdgeLabels.contains(l)) {
          // --- EDGE PROCESSING ---
          val originalDF = eShiner.filter(col("label") === lit(l))
            .select("fromId", "id", "label", "toId")

          // Standardize inferred schema for union
          val inferredEdgeFixed = inferredDF.select("fromId", "id", "label", "toId")

          val deduplicatedDF = inferredEdgeFixed.union(originalDF)
            .dropDuplicates("fromId", "toId", "label")

          writeJsonArrayStreaming(deduplicatedDF, finalDataPath.toString, fs)
          println(s"Consolidated and deduplicated EDGE label: $l")

        } else {
          // --- NODE PROCESSING ---
          val originalDF = nShiner.filter(col("label") === lit(l))
            .select("id", "label")

          // Standardize inferred schema for union
          val inferredNodeFixed = inferredDF.select("id", "label")

          val deduplicatedDF = inferredNodeFixed.union(originalDF)
            .dropDuplicates("id")

          writeJsonArrayStreaming(deduplicatedDF, finalDataPath.toString, fs)
          println(s"Consolidated and deduplicated NODE label: $l")
        }
      } else {
        // No new inferences, just copy the original filtered data
        val originalOnly = if (allEdgeLabels.contains(l)) {
          eShiner.filter(col("label") === lit(l)).select("fromId", "id", "label", "toId")
        } else {
          nShiner.filter(col("label") === lit(l)).select("id", "label")
        }
        writeJsonArrayStreaming(originalOnly, finalDataPath.toString, fs)
      }
    }
  
      
      // Optional: Clean up the messy internal shiner directory
      try {
        fs.delete(new HadoopPath(s"$finalOutputPath/$graphName"), true)
      } catch { case _: Exception => }

  }


  def runJarWithScriptCapture(home: String, jar: String, configDir: String, configFile: String, script: String, logPath: String): Int = {
      val jarPath = new File(home, jar).getAbsolutePath
      val pb = new ProcessBuilder("java", "-Xmx8G", "-jar", jarPath, configFile)
        .directory(new File(configDir))
        .redirectErrorStream(true)
      
      val process = pb.start()
      val logWriter = new PrintWriter(new File(logPath))

      // 1. Create a background thread to read logs in real-time
      val logThread = new Thread(new Runnable {
        def run(): Unit = {
          val reader = new java.io.BufferedReader(new java.io.InputStreamReader(process.getInputStream))
          var line: String = null
          while ({ line = reader.readLine(); line != null }) {
            println(s"[sHINER] $line") // See it in your console
            logWriter.println(line)     // Save to file
            logWriter.flush()
          }
        }
      })
      logThread.start()

      // 2. Send the script commands
      val out = new BufferedWriter(new OutputStreamWriter(process.getOutputStream))
      try {
        script.split("\n").foreach { line =>
          if (process.isAlive) {
            println(s"Sending command: $line")
            out.write(line)
            out.newLine()
            out.flush()
            // Reduced sleep because we are now reading logs asynchronously
            Thread.sleep(500) 
          }
        }
      } catch { 
        case e: Exception => println(s"Command Error: ${e.getMessage}")
      } finally { 
        out.close() 
      }

      // 3. Wait for the process to actually finish
      val exitCode = process.waitFor()
      logThread.join() // Ensure all logs are written
      logWriter.close()
      
      println(s"sHINER process exited with code: $exitCode")
      exitCode
    }



}