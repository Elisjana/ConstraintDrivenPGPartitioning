package pgpartitioner

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import com.typesafe.config.{Config, ConfigFactory}
import java.nio.file.Paths
import java.io.{File, PrintWriter}
import org.apache.spark.storage.StorageLevel
import java.nio.file.StandardCopyOption
import org.apache.spark.sql.expressions.Window

object MainPartitioner {


  private def writeArray(a: Array[Int], out: File): Unit = {
    if (out.getParentFile != null && !out.getParentFile.exists()) out.getParentFile.mkdirs()
    val pw = new PrintWriter(out)
    try a.foreach(pw.println) finally pw.close()
  }

  private def timed[T](label: String)(block: => T): (T, Double) = {
    println(s"\n${"=" * 60}")
    println(s"[TIMER] START: $label")
    println(s"${"=" * 60}")
    val t0     = System.currentTimeMillis()
    val result = block
    val elapsed = (System.currentTimeMillis() - t0) / 1000.0
    println(s"${"=" * 60}")
    println(f"[TIMER] END:   $label  →  ${elapsed}%.2fs")
    println(s"${"=" * 60}\n")
    (result, elapsed)
  }

  def main(args: Array[String]): Unit = {

    val totalStart = System.currentTimeMillis()

    val conf: Config = {
      val config = ConfigFactory.load("application.conf").resolve()
      println("Loaded!")
      config
    }

    val rootDir          = conf.getString("paths.rootDir")
    val baseDir          = s"$rootDir/output/neo4jExport"
    val nodesParquetPath = s"$baseDir/nodes_annotated.parquet"
    val relsParquetPath  = s"$baseDir/relations_annotated.parquet"
    val outBase          = s"$rootDir/data"
    val master           = conf.getString("sparkParquet.master")

    println(s"nodesParquetPath: $nodesParquetPath")
    println(s"relsParquetPath:  $relsParquetPath")
    println(s"outBase:          $outBase")


    /*val vizStatsDir = s"$rootDir/output/partitioner-viz/stats"
    val vizPlotsDir = s"$rootDir/output/partitioner-viz/plots"
    val vizScriptDir = s"$rootDir/output/partitioner-viz"*/

    


    // -----------------------------------------------------------
    // SPARK SESSION
    // -----------------------------------------------------------
    lazy val spark: SparkSession = SparkSession.builder()
      .appName("pgpartitioner")
      .master(master)
      .config("spark.driver.host",                   "139.91.183.76")
      .config("spark.driver.bindAddress",            "139.91.183.76")
      .config("spark.driver.memory",                 "8g")
      .config("spark.driver.maxResultSize",          "4g")
      .config("spark.local.dir",                     "/mnt/fast/spark-tmp")
      .config("spark.executor.instances",            "4")
      .config("spark.executor.memory",               "32g")
      .config("spark.executor.cores",                "8")
      .config("spark.memory.fraction",               "0.8")
      .config("spark.sql.shuffle.partitions",        "76")
      .config("spark.sql.parquet.mergeSchema",       "false")
      .config("spark.sql.parquet.compression.codec", "snappy")
      .config("spark.sql.adaptive.enabled",          "true")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .getOrCreate()

    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    //val k = conf.getInt("kahip.k")
    val k = if (args.nonEmpty) args(0).toInt else conf.getInt("kahip.k")

    val vizStatsDir  = s"$rootDir/output/partitioner-viz/stats/k$k"
    val vizPlotsDir  = s"$rootDir/output/partitioner-viz/plots/k$k"
    val vizScriptDir = s"$rootDir/output/partitioner-viz"

    // -----------------------------------------------------------
    // STEP 1 — COARSENING
    // -----------------------------------------------------------
    val (_, timeCoarsening) = timed("STEP 1 — Coarsening") {
      Coarsening.run(
        spark            = spark,
        nodesParquetPath = nodesParquetPath,
        relsParquetPath  = relsParquetPath,
        outBase          = outBase,
        k                = k,
        nodeIdCol        = "node_ID"
      )
    }

    // -----------------------------------------------------------
    // STEP 2 — INITIAL PARTITIONING (KaHIP)
    // -----------------------------------------------------------
    val kaffpaPath  = new File(conf.getString("kahip.kaffpaPath"))
    val checkerPath = new File(conf.getString("kahip.checkerPath"))

    val kahipCfg = KaHIPConfig(
      kaffpa        = kaffpaPath,
      graphChecker  = if (checkerPath.exists()) Some(checkerPath) else None,
      mode          = "fast",
      k             = k,
      seeds         = Seq(42, 7, 13, 101, 202),
      imbalance     = 0.05,
      mmapIO        = false,
      validateGraph = false,
      extraArgs     = Seq.empty
    )

    val graphFile = new File(s"$outBase/coarsened.graph")
    val outPart   = new File(s"$outBase/coarsened.part")
    val workDir   = new File(rootDir)

    val idMapCleanDF = spark.read
      .option("mergeSchema", "false")
      .parquet(s"$outBase/supernode_idmap_parquet")
      .select(
        trim(col("sid")).cast("string").as("sid"),
        col("vid").cast("int").as("vid")
      )
      .dropDuplicates("sid")
      .persist(StorageLevel.MEMORY_AND_DISK)

    println(s"[DEBUG] idMapPath=$outBase/supernode_idmap_parquet")
    idMapCleanDF.printSchema()

    val supernodesDF = spark.read.parquet(s"$outBase/coarsened_nodes_parquet")
    val weightCol =
      if (supernodesDF.columns.contains("weight"))   "weight"
      else if (supernodesDF.columns.contains("numNodes")) "numNodes"
      else if (supernodesDF.columns.contains("size")) "size"
      else throw new IllegalArgumentException(
        s"Cannot find weight column. Available: ${supernodesDF.columns.mkString(",")}"
      )

    val (supernodeWeights, timeWeights) = timed("STEP 2a — Load supernode weights") {
      supernodesDF
        .select(trim(col("sid")).cast("string").as("sid"), col(weightCol).cast("long").as("w"))
        .join(idMapCleanDF, Seq("sid"), "inner")
        .groupBy(col("vid"))
        .agg(max(col("w")).as("w"))
        .orderBy(col("vid").asc)
        .select(col("w"))
        .as[Long]
        .collect()
    }
    println(s"[KaHIP] Loaded supernodeWeights = ${supernodeWeights.length}")

    val (assignment, timeKaHIP) = timed("STEP 2b — KaHIP partitioning (all seeds)") {
      KaHIPRunner.runBest(
        cfg              = kahipCfg,
        graphFile        = graphFile,
        outPartFile      = outPart,
        workingDir       = workDir,
        vertexWeightsOpt = Some(supernodeWeights),
        csvOutDir        = Some(vizStatsDir)       // ← ADDED
      )
    }

    println(s"[KaHIP] Done. Wrote: ${outPart.getAbsolutePath}")
    println(s"[KaHIP] Assignments: ${assignment.length} vertices")

    // -----------------------------------------------------------
    // STEP 3 — UNCOARSENING
    // -----------------------------------------------------------
    val (nodePartOutDF, timeUncoarsening) = timed("STEP 3 — Uncoarsening") {
      val nodesSidDF = spark.read.parquet(nodesParquetPath)
        .select(
          col("node_ID").cast("long").as("node_ID"),
          trim(col("g_group_merged")).cast("string").as("sid")
        )

      val bcPart = spark.sparkContext.broadcast(assignment)

      val df = nodesSidDF
        .join(idMapCleanDF, Seq("sid"), "left")
        .select(col("node_ID"), col("sid"), col("vid").cast("long").as("vid"))
        .mapPartitions { it =>
          val part = bcPart.value
          it.map { row =>
            val nodeId = row.getAs[Long]("node_ID")
            val sid    = row.getAs[String]("sid")
            val vidOpt = Option(row.getAs[Long]("vid"))
            val p = vidOpt match {
              case None => -1
              case Some(vid1) =>
                val idx = (vid1 - 1).toInt
                if (idx < 0 || idx >= part.length) -1 else part(idx)
            }
            (nodeId, sid, p)
          }
        }
        .toDF("node_ID", "sid", "partition")
        .persist(StorageLevel.MEMORY_AND_DISK)

      val uncoarsenedDir = s"$outBase/uncoarsened.part.dir"
      val uncoarsenedOut = new File(s"$outBase/uncoarsened.part")

      df.orderBy(col("node_ID"))
        .select(col("partition").cast("string"))
        .write.mode("overwrite")
        .text(uncoarsenedDir)

      val partFile = new File(uncoarsenedDir).listFiles()
        .find(f => f.getName.startsWith("part-") && f.getName.endsWith(".txt"))
        .getOrElse(throw new RuntimeException(s"No part-*.txt found in $uncoarsenedDir"))

      java.nio.file.Files.move(
        partFile.toPath,
        uncoarsenedOut.toPath,
        StandardCopyOption.REPLACE_EXISTING
      )
      println(s"[UNCOARSENING] Done. Wrote: ${uncoarsenedOut.getAbsolutePath}")
      df
    }

    // -----------------------------------------------------------
    // STEP 4 — REFINE PREP
    // -----------------------------------------------------------
    val (nodesWithPartFixed, timeRefinePrep) = timed("STEP 4 — Refine prep") {
      val nodesBaseDF = spark.read.parquet(nodesParquetPath)
        .select(
          col("node_ID").cast("long").as("node_ID"),
          trim(col("g_group_merged")).cast("string").as("sid")
        )

      val nodesBaseCleanDF = nodesBaseDF
        .groupBy("node_ID")
        .agg(min(col("sid")).as("sid"))

      val nodePartOutUniqueDF = nodePartOutDF
        .select(col("node_ID").cast("long").as("node_ID"), col("partition").cast("int").as("partition"))
        .groupBy("node_ID")
        .agg(max(col("partition")).as("partition"))

      val nodesWithPart = nodesBaseCleanDF
        .join(nodePartOutUniqueDF, Seq("node_ID"), "left")
        .withColumn("partition", coalesce(col("partition"), lit(-1)))
        .withColumnRenamed("sid", "g_group_merged")
        .select("node_ID", "g_group_merged", "partition")
        .persist(StorageLevel.MEMORY_AND_DISK)

      val w = Window.partitionBy("g_group_merged").orderBy(desc("cnt"))

      val gmMajorityPartDF = nodesWithPart
        .groupBy("g_group_merged", "partition")
        .agg(count(lit(1)).as("cnt"))
        .withColumn("rn", row_number().over(w))
        .filter(col("rn") === 1)
        .select(col("g_group_merged"), col("partition").as("gm_partition"))

      val fixed = nodesWithPart
        .join(gmMajorityPartDF, Seq("g_group_merged"), "left")
        .drop("partition")
        .withColumnRenamed("gm_partition", "partition")
        .persist(StorageLevel.MEMORY_AND_DISK)

      // Sanity checks
      val miss = fixed.filter(col("partition") === -1).count()
      require(miss == 0, s"[FATAL] nodesWithPartFixed has $miss nodes with -1 partition")

      val inconsistent = fixed
        .groupBy("g_group_merged")
        .agg(countDistinct("partition").as("pCnt"))
        .filter(col("pCnt") > 1)
      require(inconsistent.count() == 0, "Still inconsistent after majority repair.")

      nodesWithPart.unpersist()
      fixed
    }

    // -----------------------------------------------------------
    // STEP 5 — REFINEMENT
    // -----------------------------------------------------------
    val (refinedNodesDF, timeRefinement) = timed("STEP 5 — Spark refinement") {
      val relsRaw = spark.read.parquet(relsParquetPath)
        .select(
          col("src_ID").cast("long").as("src_ID"),
          col("dst_ID").cast("long").as("dst_ID")
        )

      val nodeIdsDF = nodesWithPartFixed.select(col("node_ID")).distinct()

      val rels = relsRaw
        .join(broadcast(nodeIdsDF.withColumnRenamed("node_ID", "src_ID")), Seq("src_ID"), "inner")
        .join(broadcast(nodeIdsDF.withColumnRenamed("node_ID", "dst_ID")), Seq("dst_ID"), "inner")
        .persist(StorageLevel.MEMORY_AND_DISK)

      val refined = RefinementSpark.refineByGroups(
        spark   = spark,
        nodesDF = nodesWithPartFixed,
        relsDF  = rels,
        cfg     = RefinementSpark.Config(
          k                    = kahipCfg.k,
          maxIters             = 2,
          maxMovesPerIter      = 200,
          minGain              = 5L,
          imbalance            = 1.02,
          shuffleParts         = 64,
          broadcastNodeToGroup = true
        ),
        nodeIdCol    = "node_ID",
        groupCol     = "g_group_merged",
        partCol      = "partition",
        srcCol       = "src_ID",
        dstCol       = "dst_ID",
        weightColOpt = None
      ).persist(StorageLevel.MEMORY_AND_DISK)

      rels.unpersist()
      refined
    }

    // -----------------------------------------------------------
    // STEP 6 — BUILD SHINER INPUT
    // -----------------------------------------------------------
    val (_, timeSHINER) = timed("STEP 6 — Build sHINER input & write outputs") {
      val nodesOutPath    = s"$baseDir/nodes_final.parquet"
      val relsOutPath     = s"$baseDir/relations_final.parquet"
      val nodesOutPathCSV = s"$baseDir/nodes_final.csv"
      val relsOutPathCSV  = s"$baseDir/relations_final.csv"

      val nodesOrigDF = spark.read.parquet(nodesParquetPath)
      val relsOrigDF  = spark.read.parquet(relsParquetPath)

      val cfgSHINER   = buildSHINERinput.Config(keepOnlyIntraPartitionEdges = true)
      val nodesFinalDF = buildSHINERinput.buildNodesFinal(nodesOrigDF, refinedNodesDF)
      val relsFinalDF  = buildSHINERinput.buildRelsFinal(relsOrigDF, nodesFinalDF, cfgSHINER)

      val nodesForShiner = nodesFinalDF.select(
        col("node_ID").as("id"),
        coalesce(
          if (nodesFinalDF.columns.contains("labels")) col("labels") else lit(null),
          if (nodesFinalDF.columns.contains("label"))  col("label")  else lit(null),
          lit("Unknown")
        ).as("label"),
        when(
          coalesce(
            if (nodesFinalDF.columns.contains("properties_json")) col("properties_json") else lit(null),
            if (nodesFinalDF.columns.contains("properties"))      col("properties").cast("string") else lit(null),
            lit("{}")
          ).endsWith("}"),
          coalesce(
            if (nodesFinalDF.columns.contains("properties_json")) col("properties_json") else lit(null),
            if (nodesFinalDF.columns.contains("properties"))      col("properties").cast("string") else lit(null),
            lit("{}")
          )
        ).otherwise(
          concat(
            coalesce(
              if (nodesFinalDF.columns.contains("properties_json")) col("properties_json") else lit(null),
              if (nodesFinalDF.columns.contains("properties"))      col("properties").cast("string") else lit(null),
              lit("{}")
            ),
            lit("}")
          )
        ).as("properties"),
        col("partition")
      )

      val relsForShiner = relsFinalDF.select(
        monotonically_increasing_id().as("id"),
        col("src").as("fromId"),
        col("dst").as("toId"),
        coalesce(
          if (relsFinalDF.columns.contains("label"))    col("label")    else lit(null),
          if (relsFinalDF.columns.contains("rel_Type")) col("rel_Type") else lit(null),
          lit("UNDEFINED")
        ).as("label"),
        lit("{}").as("properties"),
        col("partition")
      )

      nodesForShiner.write.mode("overwrite").partitionBy("partition").parquet(nodesOutPath)
      relsForShiner.write.mode("overwrite").partitionBy("partition").parquet(relsOutPath)

      nodesForShiner.write.mode("overwrite").partitionBy("partition")
        .option("header", "true").option("quote", "\"").option("escape", "\"")
        .csv(nodesOutPathCSV)

      relsForShiner.write.mode("overwrite").partitionBy("partition")
        .option("header", "true").option("quote", "\"").option("escape", "\"")
        .csv(relsOutPathCSV)

      println(s"[OK] SUCCESS: Partitioned sHINER input written to $baseDir")
    }



    // STEP 7 — VISUALIZATION
    val (_, timeViz) = timed("STEP 7 — KaHIP Visualization") {
      KaHIPVisualizer.run(
        scriptPath = s"$rootDir/plot_pgpartitioner.py",
        statsDir   = vizStatsDir,
        plotsDir   = vizPlotsDir
      )
  }

    // -----------------------------------------------------------
    // CLEANUP & TOTAL TIME SUMMARY
    // -----------------------------------------------------------
    idMapCleanDF.unpersist()
    nodePartOutDF.unpersist()
    nodesWithPartFixed.unpersist()
    refinedNodesDF.unpersist()

    val totalTime = (System.currentTimeMillis() - totalStart) / 1000.0

    println("\n" + "=" * 60)
    println("  TIMING SUMMARY")
    println("=" * 60)

    println(f"  Step 1  — Coarsening               : ${timeCoarsening}%.2fs")
    println(f"  Step 2a — Load supernode weights    : ${timeWeights}%.2fs")
    println(f"  Step 2b — KaHIP partitioning        : ${timeKaHIP}%.2fs")
    println(f"  Step 3  — Uncoarsening              : ${timeUncoarsening}%.2fs")
    println(f"  Step 4  — Refine prep               : ${timeRefinePrep}%.2fs")
    println(f"  Step 5  — Spark refinement          : ${timeRefinement}%.2fs")
    println(f"  Step 6  — Build sHINER + write      : ${timeSHINER}%.2fs")
    println(f"  Step 7  — Visualization             : ${timeViz}%.2fs")

    println("  " + "-" * 40)
    println(f"  TOTAL                               : ${totalTime}%.2fs")
    println("=" * 60 + "\n")

    spark.stop()
  }
}