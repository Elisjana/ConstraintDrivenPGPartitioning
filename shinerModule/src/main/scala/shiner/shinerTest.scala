package shinerModule

import com.typesafe.config.{Config, ConfigFactory}
import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import java.io.{File, PrintWriter, BufferedReader, InputStreamReader}
import scala.sys.process._

object ShinerTest {

  def main(args: Array[String]): Unit = {
    val conf: Config = {
      val cwd = new File(System.getProperty("user.dir"))
      val projectRoot = if (cwd.getName == "shinerModule") cwd.getParentFile else cwd
      val configFile = new File(projectRoot, "conf/application.conf")
      ConfigFactory.parseFile(configFile).resolve()
    }

    val mode = conf.getString("shiner.mode")
    val maxK = conf.getInt("shiner.maxPartitions")
    val rootBaseDir = conf.getString("shiner.outDir")
    val nodesPath = conf.getString("shiner.nodesFinalParquet")
    val edgesPath = conf.getString("shiner.relsFinalParquet")
    val constraintsPath = conf.getString("shiner.constraintsJsonl")

    val spark = SparkSession.builder()
        .appName("ShinerPhDSyncRunner")
        .master("local[*]")
        .config("spark.sql.legacy.json.allowFeature", "true") 
        .config("spark.sql.parquet.writeLegacyFormat", "true")
        .getOrCreate()

    val fs = FileSystem.get(spark.sparkContext.hadoopConfiguration)

    if (mode.toUpperCase == "WHOLE") {
      processPartition(spark, fs, s"$rootBaseDir/whole", s"$rootBaseDir/whole/graph", "graph_all", -1, nodesPath, edgesPath, constraintsPath)
    } else {
      for (k <- 0 to maxK) {
        val baseDir = s"$rootBaseDir/part=$k"
        val gPath = s"$baseDir/graph_part_$k"
        if (new File(baseDir).exists()) {
          processPartition(spark, fs, baseDir, gPath, s"graph_part_$k", k, nodesPath, edgesPath, constraintsPath)
        }
      }
    }
    spark.stop()
  }

  def processPartition(spark: SparkSession, fs: FileSystem, baseDir: String, gPath: String, 
                       graphName: String, partId: Int, nodesPPath: String, edgesPPath: String, constraintsPPath: String): Unit = {
    
    val ggdFolder = s"$baseDir/ggds"
    val outPath = s"$baseDir/shiner_output"
    val configRunnerPath = s"$baseDir/configrunner.json"

    // --- 1. SCHEMA DISCOVERY (Target LHS Labels) ---
    val originalRules = scala.io.Source.fromFile(constraintsPPath).getLines().filter(_.trim.nonEmpty).toList
    val lhsRegex = """(?s)"sourceGP":.*?"targetGP"""".r
    val labelRegex = """"(?:label|connLabel)"\s*:\s*"([^"]+)"""".r
    
    val labelsInLHS = originalRules.flatMap { line =>
      lhsRegex.findFirstIn(line).map(lhs => labelRegex.findAllMatchIn(lhs).map(_.group(1)).toSet).getOrElse(Set.empty)
    }.toSet

    val nodeLabels = spark.read.parquet(nodesPPath).select("label").distinct().collect().map(_.getString(0)).toSet
    val edgeLabels = spark.read.parquet(edgesPPath).select("label").distinct().collect().map(_.getString(0)).toSet

    // --- 2. DATA PREPARATION (Strict Schema Alignment) ---
    val nodesP = spark.read.parquet(nodesPPath).filter(if(partId == -1) lit(true) else col("partition") === lit(partId))
    val edgesP = spark.read.parquet(edgesPPath).filter(if(partId == -1) lit(true) else col("partition") === lit(partId))

    // Capture counts for final report
    val edgeCountsBefore = try {
       edgesP.groupBy("label").count().collect().map(r => r.getString(0) -> r.getLong(1)).toMap
    } catch { case _: Exception => Map.empty[String, Long] }

    (nodeLabels ++ edgeLabels).foreach { l =>
      // Only process folders that either trigger the LHS or have existing data
      if (labelsInLHS.contains(l) || edgeCountsBefore.contains(l)) {
        val targetFolder = s"$gPath/$l"
        fs.mkdirs(new HadoopPath(targetFolder))

        val isNode = nodeLabels.contains(l)
        val df = if (isNode) {
          nodesP.filter(col("label") === lit(l))
            .select(col("id").cast("string").as("id"), col("label"))
        } else {
          edgesP.filter(col("label") === lit(l))
            .select(
              // [FIX] Use sha1 hash to generate a stable, deterministic ID from available columns
              sha1(concat(col("src"), col("dst"), col("label"))).as("id"),
              col("src").cast("string").as("fromId"),
              col("dst").cast("string").as("toId"),
              col("label")
            )
        }

        if (!df.isEmpty) {
          // [FIX] Keep label in the JSON to match sHINER's output format
          df.coalesce(1).write.mode("overwrite").json(targetFolder + "/_temp")
          val sparkFile = fs.listStatus(new HadoopPath(targetFolder + "/_temp")).find(_.getPath.getName.startsWith("part-")).get.getPath
          fs.rename(sparkFile, new HadoopPath(targetFolder + "/data.json"))
          fs.delete(new HadoopPath(targetFolder + "/_temp"), true)
        } else {
          writeLocalFile(s"$targetFolder/data.json", "[]") 
        }
      }
    }

    // --- 3. GGD & CONFIG PREPARATION ---
    if (!new File(ggdFolder).exists()) new File(ggdFolder).mkdirs()
    val ggdNames = new java.util.ArrayList[String]()
    originalRules.zipWithIndex.foreach { case (line, i) =>
      val ruleName = s"ggd${i + 1}"
      val transformed = line
        .replace("\"lhs\"", "\"sourceGP\"").replace("\"rhs\"", "\"targetGP\"")
        .replace("\"nodes\"", "\"vertices\"").replace("\"var\"", "\"variable\"")
        .replace("\"src\"", "\"fromVariable\"").replace("\"dst\"", "\"toVariable\"")
        .replace("\"sourceGP\":{", s""" "sourceGP":[{"name":"$graphName",""" )
        .replace("},\"targetGP\":{", s"""}],"sourceCons":[],"targetGP":[{"name":"$graphName",""" )
        .replace("}}", "}],\"targetCons\":[]}")
      
      writeLocalFile(s"$ggdFolder/$ruleName.json", transformed)
      cleanGGDJson(new File(s"$ggdFolder/$ruleName.json"), graphName)
      ggdNames.add(s""""$ruleName"""")
    }

    val vLabelsJson = nodeLabels.map(l => s""""$l"""").mkString(", ")
    val eLabelsJson = edgeLabels.map(l => s""""$l"""").mkString(", ")
    val edgeRestros = edgeLabels.map(l => s"""{"connLabel": "$l", "sourceLabel": "Person", "destinationLabel": "Person"}""").mkString(", ")

    writeLocalFile(s"$gPath/config.json", s"""{ "graphName": "$graphName", "graphRootDir": "${new File(gPath).getAbsolutePath}", "vertexLabels": [$vLabelsJson], "edgeLabels": [$eLabelsJson], "pathLabels": [], "edgeRestrictions": [$edgeRestros], "pathRestrictions": [] }""")
    writeLocalFile(s"$ggdFolder/config.json", s"""{"path":"$ggdFolder/", "names":[${manualJoin(ggdNames, ", ")}]}""")
    writeLocalFile(configRunnerPath, s"""{ "query": "spark", "database": "$baseDir/", "ggds": "$ggdFolder/config.json", "rawoath": "none", "rawurl": "none", "rawsave": "none", "rawpath": "none", "jdbcurl": "none", "username": "none", "pwd": "none" }""")

    // --- 4. EXECUTION ---
    val jarPath = new File(System.getProperty("user.dir"), "external-jars/gcore-interpreter-ggd-1.0-SNAPSHOT-jar-with-dependencies.jar").getAbsolutePath
    val script = s"\\v\n\\j $gPath\n\\g $ggdFolder/config.json\n\\a $graphName\n\\e\n\\c $graphName,$outPath\n\\q\n"

    val process = Seq("java", "-Xmx8g", "-cp", jarPath, "ggd.ERRunner", configRunnerPath).run(new ProcessIO(
      stdin => { val pw = new PrintWriter(stdin); pw.print(script); pw.flush(); pw.close() },
      stdout => {
        val reader = new BufferedReader(new InputStreamReader(stdout))
        var line: String = null
        while ({ line = reader.readLine(); line != null }) if (!line.contains("DEBUG")) println(s"[sHINER] $line")
      },
      stderr => { /* suppress info */ }
    ))

    // --- 5. RESULTS REPORTING ---
    if (process.exitValue() == 0) {
      println(s"\n--- POST-REASONING DELTA FOR $graphName ---")
      val outputDir = new File(outPath)
      if (outputDir.exists()) {
        outputDir.listFiles().filter(_.isDirectory).foreach { dir =>
          val countAfter = try { spark.read.json(dir.getAbsolutePath).count() } catch { case _: Exception => 0L }
          println(s"LABEL: ${dir.getName} | MATERIALIZED EDGES: ${countAfter}")
        }
      }
    }
  }

  def cleanGGDJson(file: java.io.File, currentGraphName: String): Unit = {
    val source = scala.io.Source.fromFile(file); val raw = try source.getLines().mkString("\n") finally source.close()
    var result = raw.replace("[[", "[").replace("]]", "]").replaceAll("""(?i)"name"\s*:\s*"[^"]*"""", s""""name": "$currentGraphName"""")
    result = result.replaceAll("""(?i)"targetCons"\s*:\s*"[^"]*"""", "\"targetCons\": []")
    val pw = new java.io.PrintWriter(file); try { pw.write(result) } finally { pw.close() }
  }

  def manualJoin(list: java.util.ArrayList[String], sep: String): String = {
    val sb = new StringBuilder(); var k = 0
    while (k < list.size()) { sb.append(list.get(k)); if (k < list.size() - 1) sb.append(sep); k += 1 }; sb.toString()
  }

  def writeLocalFile(path: String, content: String): Unit = {
    val writer = new PrintWriter(new File(path)); writer.write(content); writer.close()
  }
}