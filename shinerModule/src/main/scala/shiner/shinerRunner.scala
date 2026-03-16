package shinerModule

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import java.nio.charset.StandardCharsets
import java.io.{File, BufferedWriter, OutputStreamWriter, PrintWriter}

object ShinerRunner {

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

  def run(spark: SparkSession, cfg: Config): Unit = {
    implicit val s: SparkSession = spark
    import spark.implicits._
    val fs = FileSystem.get(spark.sparkContext.hadoopConfiguration)


    // 1. Determine execution context based on Mode
    val isWholeDataset = cfg.mode.toLowerCase == "whole_dataset"
    val subDirName = if (isWholeDataset) "whole_graph" else s"part=${cfg.partition}"
    
    val baseDir = s"${cfg.outDir}/$subDirName"
    val graphName = if (isWholeDataset) "full_graph" else s"graph_part_${cfg.partition}"
    
    val gPath = s"$baseDir/$graphName" 
    val ggdFolder = s"$baseDir/ggds"
    val finalOutputPath = s"$baseDir/shiner_output"
    val logFile = s"$baseDir/execution.log"

    Seq(gPath, ggdFolder, finalOutputPath).foreach(p => fs.mkdirs(new HadoopPath(p)))

    // 2. Load Data
    val nodesFull = spark.read.parquet(cfg.nodesFinalParquet)
    val relsFull = spark.read.parquet(cfg.relsFinalParquet)

    // 3. Filter Strategy
    val (nodesFiltered, relsFiltered) = if (isWholeDataset) {
      println(s"--- MODE: WHOLE DATASET ---")
      (nodesFull, relsFull)
    } else {
      println(s"--- MODE: PER PARTITION (${cfg.partition}) ---")
      (
        nodesFull.filter(col(cfg.nodePartCol) === lit(cfg.partition)),
        relsFull.filter(col(cfg.nodePartCol) === lit(cfg.partition))
      )
    }

    val nodesCount = nodesFiltered.count()
    val relsCount = relsFiltered.count()
    println(s"Nodes to process: $nodesCount")
    println(s"Edges to process: $relsCount")

    // Get ALL possible labels (Schema needs to be consistent even if data is filtered)
    val allNodeLabels = nodesFull.select(col("label")).distinct().as[String].collect().toList
    val allEdgeLabels = relsFull.select(col("label")).distinct().as[String].collect().toList

    val propSchema = MapType(StringType, StringType)
    
    val nShiner = nodesFiltered.select(
        col("id"),
        col("label"),
        from_json(col("properties"), propSchema).as("properties")
      )

    val eShiner = relsFiltered.select(
        col("id"),
        col("fromId"),
        col("toId"),
        col("label"),
        from_json(col("properties"), propSchema).as("properties")
      )

    // 4. Graph Construction (Folders & Data)
    allNodeLabels.foreach { l => 
      val labelPath = s"$gPath/$l"
      fs.mkdirs(new HadoopPath(labelPath))
      writeJsonArrayStreaming(nShiner.filter(col("label") === lit(l)), s"$labelPath/data.json", fs) 
    }

    allEdgeLabels.foreach { l => 
      val labelPath = s"$gPath/$l"
      fs.mkdirs(new HadoopPath(labelPath))
      writeJsonArrayStreaming(eShiner.filter(col("label") === lit(l)), s"$labelPath/data.json", fs) 
    }

    // 5. Extract Edge Restrictions (Always global for schema validity)
    import scala.collection.JavaConverters._
    val edgeRestrosList = relsFull.as("r")
      .join(nodesFull.as("s"), col("r.fromId") === col("s.id"))
      .join(nodesFull.as("d"), col("r.toId") === col("d.id"))
      .select(col("r.label"), col("s.label"), col("d.label"))
      .distinct()
      .toLocalIterator().asScala
      .map { row =>
        s"""{"connLabel": "${row.getString(0)}", "sourceLabel": "${row.getString(1)}", "destinationLabel": "${row.getString(2)}"}"""
      }.mkString(", ")

    // 6. GGD Transformation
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

    // 7. Config Generation
    val vLabelsJson = allNodeLabels.map(l => s""""$l"""").mkString(", ")
    val eLabelsJson = allEdgeLabels.map(l => s""""$l"""").mkString(", ")
    val absGPath = new File(gPath).getAbsolutePath
    val absBaseDir = new File(baseDir).getAbsolutePath

    writeLocalFile(s"$gPath/config.json", s"""{ "graphName": "$graphName", "graphRootDir": "$absGPath", "vertexLabels": [$vLabelsJson], "edgeLabels": [$eLabelsJson], "pathLabels": [], "edgeRestrictions": [$edgeRestrosList], "pathRestrictions": [] }""")
    writeLocalFile(s"$ggdFolder/config.json", s"""{"path":"$ggdFolder/", "names":[${ruleNames.mkString(", ")}]}""")
    writeLocalFile(s"$baseDir/runconfig.json", s"""{ "query": "spark", "database": "$absBaseDir/", "ggds": "$ggdFolder/config.json", "rawoath": "none", "rawurl": "none", "rawsave": "none", "rawpath": "none", "jdbcurl": "none", "username": "none", "pwd": "none" }""")

    // 8. Launch sHINER
    val script = s"\\j $gPath\n\\g $ggdFolder/config.json\n\\e\n\\v\n\\c $graphName,$finalOutputPath\n\\q\n"
    runJarWithScriptCapture(cfg.shinerHome, cfg.shinerJarName, baseDir, "runconfig.json", script, logFile)


    // 9. Output Consolidation & Deduplication (SAFE VERSION)
    /*println("--- Starting Output Consolidation & Deduplication ---")
    (allNodeLabels ++ allEdgeLabels).distinct.foreach { l =>
      val labelDir = s"$finalOutputPath/$l"
      val tempInferredPath = new HadoopPath(s"$finalOutputPath/$graphName/$l")
      val finalDataPath = new HadoopPath(s"$labelDir/data.json")
      
      fs.mkdirs(new HadoopPath(labelDir))

      if (fs.exists(tempInferredPath)) {
        // Try to read the inferred data
        val rawInferred = spark.read.json(tempInferredPath.toString)
        
        // CHECK: If the dataframe is empty or missing 'id', skip deduplication and use original
        if (rawInferred.columns.contains("id")) {
           var inferredDF = rawInferred.withColumn("label", lit(l))

           if (allEdgeLabels.contains(l)) {
             // --- EDGE PROCESSING ---
             val originalDF = eShiner.filter(col("label") === lit(l)).select("fromId", "id", "label", "toId")
             // Only select if columns exist in inferred data
             val colsToSelect = Seq("fromId", "id", "label", "toId").filter(inferredDF.columns.contains)
             val inferredEdgeFixed = inferredDF.select(colsToSelect.map(col): _*)

             val deduplicatedDF = inferredEdgeFixed.union(originalDF).dropDuplicates("fromId", "toId", "label")
             writeJsonArrayStreaming(deduplicatedDF, finalDataPath.toString, fs)
           } else {
             // --- NODE PROCESSING ---
             val originalDF = nShiner.filter(col("label") === lit(l)).select("id", "label")
             val inferredNodeFixed = inferredDF.select("id", "label")

             val deduplicatedDF = inferredNodeFixed.union(originalDF).dropDuplicates("id")
             writeJsonArrayStreaming(deduplicatedDF, finalDataPath.toString, fs)
           }
        } else {
           // If sHINER output is empty/invalid, just use the original data
           println(s"Note: No new inferences for label $l, using original data.")
           writeOriginalOnly(l, finalDataPath.toString)
        }
      } else {
        writeOriginalOnly(l, finalDataPath.toString)
      }
    }

    // Helper function to keep the loop clean
    def writeOriginalOnly(label: String, path: String): Unit = {
      val originalOnly = if (allEdgeLabels.contains(label)) {
        eShiner.filter(col("label") === lit(label)).select("fromId", "id", "label", "toId")
      } else {
        nShiner.filter(col("label") === lit(label)).select("id", "label")
      }
      writeJsonArrayStreaming(originalOnly, path, fs)
    }

    try { fs.delete(new HadoopPath(s"$finalOutputPath/$graphName"), true) } catch { case _: Exception => }
    println(s"Finished processing for $subDirName")
  }*/

  // 9. Output Consolidation & Deduplication (FIXED FOR INFERRED EDGES)
    println("--- Starting Output Consolidation & Deduplication ---")
    val emptyMap = typedLit(Map.empty[String, String])

    (allNodeLabels ++ allEdgeLabels).distinct.foreach { l =>
      val labelDir = s"$finalOutputPath/$l"
      val tempInferredPath = new HadoopPath(s"$finalOutputPath/$graphName/$l")
      val finalDataPath = new HadoopPath(s"$labelDir/data.json")
      
      fs.mkdirs(new HadoopPath(labelDir))

      if (fs.exists(tempInferredPath)) {
        val rawInferred = spark.read.json(tempInferredPath.toString)
        
        // Check if there is actually data (not just [])
        if (!rawInferred.isEmpty) {
           val inferredDF = rawInferred.withColumn("label", lit(l))

           if (allEdgeLabels.contains(l)) {


             // --- EDGE PROCESSING ---
                val originalDF = eShiner.filter(col("label") === lit(l))

                // 1. Prepare Inferred Data (Safe from recursion error)
                val inferredBase = inferredDF.withColumn("label", lit(l))

                val inferredWithId = if (inferredBase.columns.contains("id")) {
                  inferredBase.withColumn("id", col("id").cast("string")) 
                } else {
                  // Add a null string ID column if sHINER didn't provide one
                  inferredBase.withColumn("id", lit(null).cast("string"))
                }

                val inferredEdgeFixed = inferredWithId.select(
                  col("fromId").cast("long"),
                  col("id"), // Keep as string to support sHINER string IDs
                  col("label"),
                  col("toId").cast("long")
                )

                // 2. Prepare Original Data (Cast ID to String to match sHINER for union and join)
                val originalEdgeFixed = originalDF.select(
                  col("fromId").cast("long"),
                  col("id").cast("string").as("id"),
                  col("label"),
                  col("toId").cast("long")
                )

                val deduplicatedDF = inferredEdgeFixed
                  .union(originalEdgeFixed)
                  .dropDuplicates("fromId", "toId", "label")
                  // 3. JOIN to fetch properties for original data using String-to-String matching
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

              // 1. Prepare Inferred Data (Safe from Long-cast deletion)
              val inferredNodeBase = inferredDF.withColumn("label", lit(l))
              val inferredNodeWithId = if (inferredNodeBase.columns.contains("id")) {
                // Keep as string to support sHINER string IDs
                inferredNodeBase.withColumn("id", col("id").cast("string"))
              } else {
                inferredNodeBase.withColumn("id", lit(null).cast("string"))
              }

              val inferredNodeFixed = inferredNodeWithId.select(
                col("id"), 
                col("label")
              )

              // 2. Prepare Original Data (Force String for the Union and Join)
              val originalNodeFixed = originalDF.select(
                col("id").cast("string").as("id"),
                col("label")
              )

              // 3. Deduplicate and Recover Properties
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

    // Helper function updated to include properties
    def writeOriginalOnly(label: String, path: String): Unit = {
      val originalOnly = if (allEdgeLabels.contains(label)) {
        eShiner.filter(col("label") === lit(label)).select("fromId", "id", "label", "toId", "properties")
      } else {
        nShiner.filter(col("label") === lit(label)).select("id", "label", "properties")
      }
      writeJsonArrayStreaming(originalOnly, path, fs)
    }

    try { fs.delete(new HadoopPath(s"$finalOutputPath/$graphName"), true) } catch { case _: Exception => }
    println(s"Finished processing for $subDirName")

  }


  def runJarWithScriptCapture(home: String, jar: String, configDir: String, configFile: String, script: String, logPath: String): Int = {
      val jarPath = new File(home, jar).getAbsolutePath
      val pb = new ProcessBuilder("java", "-Xmx8G", "-jar", jarPath, configFile)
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