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

  def main(args: Array[String]): Unit = {

    val conf: Config = {
        val baseDir = System.getProperty("user.dir")
        val file    = new File(baseDir + "/../conf/application.conf")
        println(s"Loading config from: ${file.getAbsolutePath}, exists=${file.exists()}")
        if (!file.exists()) {
            throw new RuntimeException(s"Config file NOT FOUND at ${file.getAbsolutePath}")
        }
        ConfigFactory.parseFile(file).resolve()
    }

    val rootDir          = conf.getString("paths.rootDir")
    val baseDir          = s"$rootDir/output/neo4jExport"
    val nodesParquetPath = s"$baseDir/nodes_annotated.parquet"
    val relsParquetPath  = s"$baseDir/relations_annotated.parquet"
    val outBase         = s"$rootDir/data"

    //val appName = conf.getString("sparkParquet.appName")
    val master  = conf.getString("sparkParquet.master")


    println(s"nodesParquetPath: $nodesParquetPath")
    println(s"relsParquetPath:  $relsParquetPath")
    println(s"outBase:          $outBase")



    // -----------------------------------------------------------
    // SPARK SESSION
    // -----------------------------------------------------------
    val spark = SparkSession.builder()
      .appName("ConstraintDrivenPGPartitioning - MainPartitioner")
      .master(master)
      .getOrCreate()

    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    // -----------------------------------------------------------
    // COARSENING STEP
    // -----------------------------------------------------------
    val k = conf.getInt("kahip.k")

    Coarsening.run(
      spark            = spark,
      nodesParquetPath = nodesParquetPath,
      relsParquetPath  = relsParquetPath,
      outBase          = outBase,
      k                = k,
      nodeIdCol        = "node_ID"
    )

    // -----------------------------------------------------------
    // INITIAL PARTITIONING STEP (KaHIP)
    // -----------------------------------------------------------
    //val kaffpaPath  = new File(s"$rootDir/tools/kahip/deploy/kaffpa")
    //val checkerPath = new File(s"$rootDir/tools/kahip/deploy/graph_checker")

    val kaffpaPath  = new File(conf.getString("kahip.kaffpaPath"))
    val checkerPath = new File(conf.getString("kahip.checkerPath"))



    val kahipCfg = KaHIPConfig(
      kaffpa        = kaffpaPath,
      graphChecker  = if (checkerPath.exists()) Some(checkerPath) else None,
      mode          = "strong",                 // fast | eco | strong (your runner)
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

   
    val idMapPath = s"$outBase/supernode_idmap_parquet"
    val idMapCleanDF = spark.read.parquet(idMapPath)
      .select(
        trim(col("sid")).cast("string").as("sid"),
        col("vid").cast("int").as("vid")
      )
      .dropDuplicates("sid")
      .persist(StorageLevel.MEMORY_AND_DISK)

    println(s"[DEBUG] idMapPath=$idMapPath")
    idMapCleanDF.printSchema()

    
    val supernodesPath = s"$outBase/coarsened_nodes_parquet"
    val supernodesDF   = spark.read.parquet(supernodesPath)

    val weightCol =
      if (supernodesDF.columns.contains("weight")) "weight"
      else if (supernodesDF.columns.contains("numNodes")) "numNodes"
      else if (supernodesDF.columns.contains("size")) "size"
      else throw new IllegalArgumentException(
        s"Cannot find weight column. Available: ${supernodesDF.columns.mkString(",")}"
      )

    val supernodeWeights: Array[Long] =
      supernodesDF
        .select(trim(col("sid")).cast("string").as("sid"), col(weightCol).cast("long").as("w"))
        .join(idMapCleanDF, Seq("sid"), "inner")
        .groupBy(col("vid"))
        .agg(max(col("w")).as("w"))
        .orderBy(col("vid").asc)
        .select(col("w"))
        .as[Long]
        .collect()

    println(s"[KaHIP] Loaded supernodeWeights = ${supernodeWeights.length}")

    val assignment: Array[Int] =
      KaHIPRunner.runBest(
        cfg              = kahipCfg,
        graphFile        = graphFile,
        outPartFile      = outPart,
        workingDir       = workDir,
        vertexWeightsOpt = Some(supernodeWeights)
      )

    println(s"[KaHIP] Done. Wrote: ${outPart.getAbsolutePath}")
    println(s"[KaHIP] Assignments: ${assignment.length} vertices")


    // -----------------------------------------------------------
    // UNCOARSENING STEP (NO-SPLIT gM => sid == g_group_merged)
    // -----------------------------------------------------------
    val nodesSidDF = spark.read.parquet(nodesParquetPath)
      .select(
        col("node_ID").cast("long").as("node_ID"),
        trim(col("g_group_merged")).cast("string").as("sid")
      )

    val bcPart = spark.sparkContext.broadcast(assignment)

    val nodePartOutDF = nodesSidDF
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

    nodePartOutDF
        .orderBy(col("node_ID"))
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


    // ------------------------------------------------------------
    // REFINE-PREP: build nodesWithPart with the columns refinement expects
    // Required by RefinementSpark.refineByGroups:
    // nodeIdCol, groupCol, partCol must exist in nodesDF
    // ------------------------------------------------------------
      val nodesBaseDF = spark.read.parquet(nodesParquetPath)
      .select(
          col("node_ID").cast("long").as("node_ID"),
          trim(col("g_group_merged")).cast("string").as("sid")   // sid = gM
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

      val gmMajorityPartDF =
      nodesWithPart
          .groupBy("g_group_merged", "partition")
          .agg(count(lit(1)).as("cnt"))
          .withColumn("rn", row_number().over(w))
          .filter(col("rn") === 1)
          .select(col("g_group_merged"), col("partition").as("gm_partition"))


      val nodesWithPartFixed =
      nodesWithPart
          .join(gmMajorityPartDF, Seq("g_group_merged"), "left")
          .drop("partition")
          .withColumnRenamed("gm_partition", "partition")
          .persist(StorageLevel.MEMORY_AND_DISK)



      // ------------------------------------------------------------
      // Sanity checks (keep them)
      // ------------------------------------------------------------
      val miss = nodesWithPartFixed.filter(col("partition") === -1).count()
      require(miss == 0, s"[FATAL] nodesWithPartFixed has $miss nodes with -1 partition")

      val inconsistent = nodesWithPartFixed
      .groupBy("g_group_merged")
      .agg(countDistinct("partition").as("pCnt"))
      .filter(col("pCnt") > 1)

      require(inconsistent.count() == 0, "Still inconsistent after majority repair (should not happen).")



      // ------------------------------------------------------------
      // Load & prepare edges (type + filter)
      // ------------------------------------------------------------
      val relsRaw = spark.read.parquet(relsParquetPath)
      .select(
          col("src_ID").cast("long").as("src_ID"),
          col("dst_ID").cast("long").as("dst_ID")
      )

      val nodeIdsDF = nodesWithPart.select(col("node_ID")).distinct()

      val rels = relsRaw
      .join(broadcast(nodeIdsDF.withColumnRenamed("node_ID", "src_ID")), Seq("src_ID"), "inner")
      .join(broadcast(nodeIdsDF.withColumnRenamed("node_ID", "dst_ID")), Seq("dst_ID"), "inner")
      .persist(StorageLevel.MEMORY_AND_DISK)



      // ------------------------------------------------------------
      // Call refinement with CORRECT column names
      // ------------------------------------------------------------
      val refinedNodesDF = RefinementSpark.refineByGroups(
          spark    = spark,
          nodesDF  = nodesWithPartFixed,
          relsDF   = rels,
          cfg      = RefinementSpark.Config(
              k                   = kahipCfg.k,
              maxIters            = 2,
              maxMovesPerIter     = 200,
              minGain             = 5L,
              imbalance           = 1.02,
              shuffleParts        = 64,
              broadcastNodeToGroup = true
          ),
          nodeIdCol    = "node_ID",
          groupCol     = "g_group_merged",   
          partCol      = "partition",
          srcCol       = "src_ID",
          dstCol       = "dst_ID",
          weightColOpt = None

      ).persist(StorageLevel.MEMORY_AND_DISK)



    // -----------------------------------------------------------
    // BUILD sHINER INPUT FROM ORIGINAL DATA (FINAL VERSION)
    // -----------------------------------------------------------

    val nodesOutPath     = s"$baseDir/nodes_final.parquet"
    val relsOutPath      = s"$baseDir/relations_final.parquet"
    val nodesOutPathCSV  = s"$baseDir/nodes_final.csv"
    val relsOutPathCSV   = s"$baseDir/relations_final.csv"

    val intraOnly        = true

    // 1. DEFINE nodesOrigDF and relsOrigDF
    val nodesOrigDF = spark.read.parquet(nodesParquetPath)
    val relsOrigDF  = spark.read.parquet(relsParquetPath)

    // 2. DEFINE THE CONFIG
    val cfgSHINER = buildSHINERinput.Config(
      keepOnlyIntraPartitionEdges = intraOnly
    )

    // 3. CALL THE BUILD FUNCTIONS
    val nodesFinalDF = buildSHINERinput.buildNodesFinal(nodesOrigDF, refinedNodesDF)
    val relsFinalDF  = buildSHINERinput.buildRelsFinal(relsOrigDF, nodesFinalDF, cfgSHINER)

    // 4. IMPROVED NODE MAPPING: KEEP partition column for Spark folder structure
    val nodesForShiner = nodesFinalDF.select(
        col("node_ID").as("id"),
        coalesce(
          if (nodesFinalDF.columns.contains("labels")) col("labels") else lit(null),
          if (nodesFinalDF.columns.contains("label")) col("label") else lit(null),
          lit("Unknown") 
        ).as("label"),
        when(
          coalesce(
            if (nodesFinalDF.columns.contains("properties_json")) col("properties_json") else lit(null),
            if (nodesFinalDF.columns.contains("properties")) col("properties").cast("string") else lit(null),
            lit("{}")
          ).endsWith("}"), 
          coalesce(
            if (nodesFinalDF.columns.contains("properties_json")) col("properties_json") else lit(null),
            if (nodesFinalDF.columns.contains("properties")) col("properties").cast("string") else lit(null),
            lit("{}")
          )
        ).otherwise(
          concat(
            coalesce(
              if (nodesFinalDF.columns.contains("properties_json")) col("properties_json") else lit(null),
              if (nodesFinalDF.columns.contains("properties")) col("properties").cast("string") else lit(null),
              lit("{}")
            ), 
            lit("}")
          )
        ).as("properties"),
        // KEEP THIS: Required for the partitionBy logic
        col("partition")
    )

    // 5. IMPROVED EDGE MAPPING: Include partition column
    val relsForShiner = relsFinalDF.select(
        monotonically_increasing_id().as("id"), 
        col("src").as("fromId"),
        col("dst").as("toId"),
        coalesce(
          if (relsFinalDF.columns.contains("label")) col("label") else lit(null),
          if (relsFinalDF.columns.contains("rel_Type")) col("rel_Type") else lit(null),
          lit("UNDEFINED")
        ).as("label"),
        lit("{}").as("properties"),
        // KEEP THIS: Required for the partitionBy logic
        col("partition")
    )

    // 6. WRITE OUTPUTS: Use partitionBy("partition")
    // This removes the column from the data but creates folders like partition=0/
    nodesForShiner.write
      .mode("overwrite")
      .partitionBy("partition")
      .parquet(nodesOutPath)

    relsForShiner.write
      .mode("overwrite")
      .partitionBy("partition")
      .parquet(relsOutPath)

    // 7. CSV Exports (Also partitioned for easy debugging)
    nodesForShiner.write
      .mode("overwrite")
      .partitionBy("partition")
      .option("header", "true")
      .option("quote", "\"")
      .option("escape", "\"")
      .csv(nodesOutPathCSV)

    relsForShiner.write
      .mode("overwrite")
      .partitionBy("partition")
      .option("header", "true")
      .option("quote", "\"")
      .option("escape", "\"")
      .csv(relsOutPathCSV)

    println(s"[OK] SUCCESS: Partitioned sHINER input written to $baseDir")

    idMapCleanDF.unpersist()
    nodePartOutDF.unpersist()
    nodesWithPart.unpersist()
    refinedNodesDF.unpersist()
    spark.stop()
  }
}