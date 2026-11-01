package partitioningModule

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import com.typesafe.config.{Config, ConfigFactory}
import java.nio.file.Paths
import java.io.{File, FileWriter, PrintWriter}
import org.apache.spark.storage.StorageLevel
import java.nio.file.StandardCopyOption
import org.apache.spark.sql.expressions.Window
import scala.util.Try


object MainPartitioner {

      private def writeArray(a: Array[Int], out: File): Unit = {
            if (out.getParentFile != null && !out.getParentFile.exists()) 
                  out.getParentFile.mkdirs()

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
            val config = ConfigFactory.load().resolve()
            println(s"[DEBUG] Loaded config; activeDataset=${config.getString("activeDataset")}")
            config
      }

      val rootDir              = conf.getString("paths.rootDir")
      val baseDir              = s"$rootDir/output/neo4jExport"
      val outBase              = s"$rootDir/data"
      val master           = conf.getString("sparkParquet.master")

      val inputBaseDir  = if (conf.hasPath("paths.distributedInputDir")) conf.getString("paths.distributedInputDir") else baseDir
      val outputBaseDir = if (conf.hasPath("paths.distributedOutputDir")) conf.getString("paths.distributedOutputDir") else baseDir
      val sparkOutBase  = if (conf.hasPath("paths.distributedIntermediateDir")) conf.getString("paths.distributedIntermediateDir") else outBase

      val nodesParquetPath     = s"$inputBaseDir/nodes_annotated.parquet"
      val relsParquetPath      = s"$inputBaseDir/relations_annotated.parquet"
      val groupRelsParquetPath = s"$inputBaseDir/annotated_group_relations.parquet"

      println(s"nodesParquetPath:     $nodesParquetPath")
      println(s"relsParquetPath:      $relsParquetPath")
      println(s"groupRelsParquetPath: $groupRelsParquetPath")
      println(s"outBase:              $outBase")
      println(s"outputBaseDir:        $outputBaseDir")



    
      lazy val spark: SparkSession = SparkSession.builder()
          .appName("partitioningModule")
          .master(master)
          .config("spark.driver.memory",                 "8g")
          .config("spark.driver.maxResultSize",          "4g")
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

      val k = if (args.nonEmpty) args(0).toInt else conf.getInt("kahip.k")

      val vizStatsDir  = s"$rootDir/output/partitioner-viz/stats/k$k"
      val vizPlotsDir  = s"$rootDir/output/partitioner-viz/plots/k$k"
      val vizScriptDir = s"$rootDir/output/partitioner-viz"

      
      val timeCoarsening: Double = {
      val graphFile    = new File(s"$outBase/coarsened.graph")
      val idMapParquet = new File(s"$outBase/supernode_idmap_parquet")

      if (graphFile.exists() && idMapParquet.exists()) {
          println(s"\n[COARSENING] Cached supergraph found — skipping for k=$k")
          println(s"[COARSENING] (delete $outBase/coarsened.graph to force re-run)\n")
          0.0

      } else {
            val (_, t) = timed("STEP 1 — Coarsening") {
                  Coarsening.run(
                  spark                = spark,
                  nodesParquetPath     = nodesParquetPath,
                  relsParquetPath      = relsParquetPath,
                  groupRelsParquetPath = groupRelsParquetPath,
                  outBase              = outBase,
                  k                    = k,
                  nodeIdCol            = "node_ID"
                  )
            }
            t
      }
    }

    val kaffpaPath  = new File(conf.getString("kahip.kaffpaPath"))
    val checkerPath = new File(conf.getString("kahip.checkerPath"))
    val kahipImbalance = Try(conf.getDouble("kahip.imbalance")).getOrElse(0.20)
    val kahipMode = Try(conf.getString("kahip.mode")).getOrElse("strong")

    val kahipCfg = KaHIPConfig(
          kaffpa        = kaffpaPath,
          graphChecker  = if (checkerPath.exists()) Some(checkerPath) else None,
          mode          = kahipMode,
          k             = k,
          seeds         = Seq(42, 7, 13, 101, 202),
          imbalance     = kahipImbalance,
          mmapIO        = false,
          validateGraph = false,
          extraArgs     = Seq.empty
    )

    val graphFile = new File(s"$outBase/coarsened.graph")
    val outPart   = new File(s"$outBase/coarsened.part")
    val workDir   = new File(rootDir)

    val idMapCleanDF = spark.read
            .option("mergeSchema", "false")
            .parquet(s"$sparkOutBase/supernode_idmap_parquet")
            .select(
                  trim(col("sid")).cast("string").as("sid"),
                  col("vid").cast("int").as("vid")
            )
            .dropDuplicates("sid")
            .persist(StorageLevel.MEMORY_AND_DISK)

    println(s"[DEBUG] idMapPath=$sparkOutBase/supernode_idmap_parquet")
    idMapCleanDF.printSchema()



    val supernodesDF = spark.read.parquet(s"$sparkOutBase/coarsened_nodes_parquet")
    val weightCol =
      if (supernodesDF.columns.contains("weight"))   
            "weight"
      else if (supernodesDF.columns.contains("numNodes")) 
            "numNodes"
      else if (supernodesDF.columns.contains("size")) 
            "size"
      else 
            throw new IllegalArgumentException(s"Cannot find weight column. Available: ${supernodesDF.columns.mkString(",")}"
      )

    val (supernodeWeights, timeWeights) = timed("STEP 2a — Load supernode weights") {
     
      supernodesDF
            .select(trim(col("sid")).cast("string").as("sid"), col(weightCol).cast("long").as("w"))
            .join(idMapCleanDF, Seq("sid"), "inner")
            .groupBy(col("vid"))
            .agg(sum(col("w")).as("w"))
            .orderBy(col("vid").asc)
            .select(col("w"))
            .as[Long]
            .collect()
    }
    println(s"[KaHIP] Loaded supernodeWeights = ${supernodeWeights.length}")

    val vidWeightDF = supernodesDF
          .select(trim(col("sid")).cast("string").as("sid"), col(weightCol).cast("long").as("w"))
          .join(idMapCleanDF, Seq("sid"), "inner")
          .groupBy(col("vid"))
          .agg(sum(col("w")).as("w"))
          .select(col("vid").cast("string").as("gid"), col("w").as("gWeight"))
          .persist(StorageLevel.MEMORY_AND_DISK)

    val (assignment, timeKaHIP) = timed("STEP 2b — KaHIP partitioning (all seeds)") {
      KaHIPRunner.runBest(
            cfg              = kahipCfg,
            graphFile        = graphFile,
            outPartFile      = outPart,
            workingDir       = workDir,
            vertexWeightsOpt = Some(supernodeWeights),
            csvOutDir        = Some(vizStatsDir)       
      )
    }

    println(s"[KaHIP] Done. Wrote: ${outPart.getAbsolutePath}")
    println(s"[KaHIP] Assignments: ${assignment.length} vertices")

    val structEdgeRows = spark.read
          .option("mergeSchema", "false")
          .parquet(s"$sparkOutBase/coarsened_edges_undirected_parquet")
          .select(col("uId").cast("int"), col("vId").cast("int"), col("weight").cast("long"))
          .collect()

    val partArr    = assignment
    val nSuper     = partArr.length
    var structuralCut = 0L
    val intraW     = Array.fill[Long](k)(0L)
    val interW     = Array.fill[Long](k)(0L)
    val totalEdgeW = structEdgeRows.map(_.getLong(2)).sum

    for (r <- structEdgeRows) {
          val u = r.getInt(0) - 1;  val v = r.getInt(1) - 1;  val w = r.getLong(2)

          if (u >= 0 && v >= 0 && u < nSuper && v < nSuper) {
                val pu = partArr(u);  val pv = partArr(v)
                
                if (pu >= 0 && pu < k && pv >= 0 && pv < k) {
                      if (pu == pv) 
                            { intraW(pu) += w }
                      else 
                            { structuralCut += w; interW(pu) += w; interW(pv) += w }
                }
          }
    }

    val partW = Array.fill[Long](k)(0L)
    for (i <- partArr.indices) {
        
        val p = partArr(i)

        if (p >= 0 && p < k && i < supernodeWeights.length) 
            partW(p) += supernodeWeights(i)
    }


    val totalW   = partW.sum.toDouble
    val idealW   = totalW / k
    val maxBalPart = if (idealW == 0.0) 0.0 else partW.map(_ / idealW).max
    val globalLoc  = if (totalEdgeW == 0) 100.0 else (totalEdgeW - structuralCut).toDouble / totalEdgeW * 100.0

    val semVidFile = new File(s"$outBase/semantic_vids.csv")
    val (semTotal, semRespected) = if (semVidFile.exists()) {
          val lines = scala.io.Source.fromFile(semVidFile).getLines().drop(1).toArray
          val total = lines.length
          val resp  = lines.count { line =>
                val p = line.trim.split(",")
                if (p.length == 2) Try {
                  val u = p(0).trim.toInt - 1
                  val v = p(1).trim.toInt - 1
                  u >= 0 && v >= 0 && u < partArr.length && v < partArr.length && partArr(u) == partArr(v)
                }.getOrElse(false) else false
          }
          (total, resp)

    } else (0, 0)
        val semPct = if (semTotal > 0) semRespected * 100.0 / semTotal else 0.0

    val tbar = "=" * 72
    val tsep = "-" * 72

    println()
    println(tbar)
    println(s"  PARTITION QUALITY METRICS  --  k = $k")
    println(tbar)
    println("  %-6s  %-13s  %-11s  %-14s  %s".format(
      "Part", "NodeWeight", "BalRatio", "InterEdgeW", "Locality%"))
    println(tsep)



    for (p <- 0 until k) {
            val bal = if (idealW == 0) 0.0 else partW(p) / idealW
            val tot = intraW(p) + interW(p)
            val loc = if (tot == 0) 100.0 else intraW(p).toDouble / tot * 100.0
            println("  %-6d  %-13d  %-11.4f  %-14d  %.2f%%".format(p, partW(p), bal, interW(p), loc))
    }
    println(tsep)
    println("  %-6s  %-13d  %-11.4f  %-14d  %.2f%%  (global)".format(
        "TOT", totalW.toLong, maxBalPart, structuralCut, globalLoc))

    if (semTotal > 0)
            println("  Semantic guidance: %d/%d pairs co-partitioned (%.1f%%)".format(
            semRespected, semTotal, semPct))

    println(tbar)
    println()



    val metricsDir = new File(vizStatsDir)
    if (!metricsDir.exists()) 
          metricsDir.mkdirs()

    val metricsFile = new File(vizStatsDir, s"partition_metrics_k$k.csv")
    val mPw = new PrintWriter(metricsFile, "UTF-8")


      try {
            mPw.println("partition,node_weight,ideal_weight,balance_ratio,intra_edge_weight,inter_edge_weight,locality_pct")
            for (p <- 0 until k) {
                  val bal = if (idealW == 0) 0.0 else partW(p) / idealW
                  val tot = intraW(p) + interW(p)
                  val loc = if (tot == 0) 100.0 else intraW(p).toDouble / tot * 100.0

                  mPw.println("%.0f,%.0f,%.0f,%.6f,%.0f,%.0f,%.2f".format(
                        p.toDouble, partW(p).toDouble, idealW, bal,
                        intraW(p).toDouble, interW(p).toDouble, loc)
                  )
            }
      } finally 
            mPw.close()

      println(s"[METRICS] Written: ${metricsFile.getAbsolutePath}")




      val summaryFile = new File(s"$vizStatsDir/kahip_summary_k$k.csv")
      if (summaryFile.exists()) {
            val apw = new PrintWriter(new FileWriter(summaryFile, true))
            try {
                  apw.println(s"structural_cut,$structuralCut")
                  apw.println("global_locality_pct,%.2f".format(globalLoc))
                  apw.println("max_balance_ratio,%.6f".format(maxBalPart))
                  if (semTotal > 0) {
                  apw.println(s"semantic_pairs_total,$semTotal")
                  apw.println(s"semantic_pairs_colocated,$semRespected")
                  apw.println("semantic_respect_pct,%.2f".format(semPct))
                  }

            } finally 
                  apw.close()
      }

      val (nodePartOutDF, timeUncoarsening) = timed("STEP 3 — Uncoarsening") {

            val nodesSidDF = spark.read.parquet(nodesParquetPath)
                  .select(
                        col("node_ID").cast("long").as("node_ID"),
                        trim(col("g_group_merged")).cast("string").as("sid")
                  )

            Uncoarsening.uncoarsenSpark(
                  spark      = spark,
                  nodesSidDF = nodesSidDF,
                  idMapDF    = idMapCleanDF,
                  assignment = assignment,
                  outBase    = sparkOutBase
            )
      }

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


            val miss = fixed.filter(col("partition") === -1).count()
            require(miss == 0, s"[FATAL] nodesWithPartFixed has $miss nodes with -1 partition")

            val inconsistent = fixed
                  .groupBy("g_group_merged")
                  .agg(countDistinct("partition").as("pCnt"))
                  .filter(col("pCnt") > 1)

            require(inconsistent.count() == 0, "Still inconsistent after majority repair.")

            nodesWithPart.unpersist()

            val fixedWithVid = fixed
                  .join(idMapCleanDF.withColumnRenamed("sid", "g_group_merged"), Seq("g_group_merged"), "left")
                  .persist(StorageLevel.MEMORY_AND_DISK)

            val missingVid = fixedWithVid.filter(col("vid").isNull).count()
            require(missingVid == 0, s"[FATAL] fixedWithVid has $missingVid nodes with no vid mapping")

            fixed.unpersist()

            fixedWithVid
      }

      val refinementMode = Try(conf.getString("kahip.refinementMode")).getOrElse("semantic")
      val (refinedNodesDF, timeRefinement) =
            if (refinementMode == "match") timed("STEP 5 — Match-driven refinement") {
                  MatchRefinement.refine(
                        spark            = spark,
                        nodePartDF       = nodesWithPartFixed.select(col("node_ID"), col("partition")),
                        nodesParquetPath = nodesParquetPath,
                        relsParquetPath  = relsParquetPath,
                        constraintsPath  = Try(conf.getString("paths.jsonConstraints")).getOrElse(""),
                        cfg              = MatchRefinement.Config(
                              k         = kahipCfg.k,
                              imbalance = Try(conf.getDouble("kahip.matchRefineImbalance")).getOrElse(0.10),
                              maxRounds = Try(conf.getInt("kahip.matchRefineRounds")).getOrElse(40),
                              alpha     = Try(conf.getDouble("kahip.edgeWeightAlpha")).toOption
                        )
                  )
            } else timed("STEP 5 — Spark refinement") {
            val constraintsPathForWeights = Try(conf.getString("paths.jsonConstraints")).getOrElse("")
            val lhsEdgeTypes: Set[String] = if (constraintsPathForWeights.isEmpty) Set.empty else {
                  try {
                        spark.read.json(s"file://$constraintsPathForWeights")
                              .select(explode(concat(col("lhs.edges"), col("rhs.edges"))).as("e"))
                              .select(col("e.label"))
                              .distinct()
                              .collect()
                              .flatMap(r => Option(r.getString(0)))
                              .toSet
                  } catch { case e: Exception =>
                        println(s"[WARN][REFINE] Could not load constraint edge types from $constraintsPathForWeights: ${e.getMessage}")
                        Set.empty[String]
                  }
            }
            val lhsEdgeWeight = Try(conf.getLong("kahip.lhsEdgeWeight")).getOrElse(500L)
            println(s"[REFINE] constraintEdgeTypes (LHS+RHS)=$lhsEdgeTypes  edgeWeight=$lhsEdgeWeight")

            val relsRaw = spark.read.parquet(relsParquetPath)
                  .select(
                        col("src_ID").cast("long").as("src_ID"),
                        col("dst_ID").cast("long").as("dst_ID"),
                        col("rel_Type")
                  )

            val nodeIdsDF = nodesWithPartFixed.select(col("node_ID")).distinct()

            val rels = relsRaw
                  .join(broadcast(nodeIdsDF.withColumnRenamed("node_ID", "src_ID")), Seq("src_ID"), "inner")
                  .join(broadcast(nodeIdsDF.withColumnRenamed("node_ID", "dst_ID")), Seq("dst_ID"), "inner")
                  .withColumn("edgeWeight",
                        when(col("rel_Type").isin(lhsEdgeTypes.toSeq: _*), lit(lhsEdgeWeight)).otherwise(lit(1L)))
                  .persist(StorageLevel.MEMORY_AND_DISK)

            val semanticVidFile = new File(s"$outBase/semantic_vids.csv")
            val pinnedEdgesDFOpt: Option[org.apache.spark.sql.DataFrame] =
                  if (semanticVidFile.exists()) {
                        val semanticEdgeWeightFile = new File(s"$outBase/semantic_edge_weight.txt")
                        val semanticEdgeWeightForRefine =
                              if (semanticEdgeWeightFile.exists())
                                    scala.io.Source.fromFile(semanticEdgeWeightFile).mkString.trim.toLong
                              else
                                    Try(conf.getLong("kahip.semanticEdgeWeight")).getOrElse(50000L)
                        Some(
                              {
                                    import spark.implicits._
                                    val rows = scala.io.Source.fromFile(semanticVidFile).getLines()
                                          .drop(1)
                                          .filter(_.trim.nonEmpty)
                                          .map { line =>
                                                val parts = line.split(",")
                                                (parts(0).trim, parts(1).trim)
                                          }.toSeq
                                    rows.toDF("gid", "ng")
                                          .withColumn("w", lit(semanticEdgeWeightForRefine))
                              }
                        )
                  } else None

            val refined = RefinementSpark.refineByGroups(
                  spark   = spark,
                  nodesDF = nodesWithPartFixed,
                  relsDF  = rels,

                  cfg     = RefinementSpark.Config(
                        k                    = kahipCfg.k,
                        maxIters             = 5,
                        maxMovesPerIter      = 200,
                        minGain              = 5L,
                        imbalance            = 1.02,
                        shuffleParts         = 64,
                        broadcastNodeToGroup = true
                  ),

                  nodeIdCol     = "node_ID",
                  groupCol      = "vid",
                  partCol       = "partition",
                  srcCol        = "src_ID",
                  dstCol        = "dst_ID",
                  weightColOpt  = Some("edgeWeight"),
                  pinnedEdgesDF = pinnedEdgesDFOpt,
                  groupWeightDF = Some(vidWeightDF)

                  ).persist(StorageLevel.MEMORY_AND_DISK)

                  rels.unpersist()

                  refined
            }

            val nodesOrigDF = spark.read.parquet(nodesParquetPath)
            val relsOrigDF  = spark.read.parquet(relsParquetPath)

      val ((allAssignmentsDF, ghostEdgesDF), timeGhost) =
            timed("STEP 5.5 — Node replication SKIPPED (replication disabled for this run)") {
            val baseParts = refinedNodesDF
                  .select(col("node_ID").cast("long").as("node_ID"), col("partition").cast("int").as("partition"))
                  .dropDuplicates("node_ID")
                  .withColumn("is_ghost", lit(false))

            val emptyGhostEdges = spark.createDataFrame(
                  spark.sparkContext.emptyRDD[org.apache.spark.sql.Row],
                  org.apache.spark.sql.types.StructType(Seq(
                  org.apache.spark.sql.types.StructField("src_ID", org.apache.spark.sql.types.LongType),
                  org.apache.spark.sql.types.StructField("dst_ID", org.apache.spark.sql.types.LongType),
                  org.apache.spark.sql.types.StructField("partition", org.apache.spark.sql.types.IntegerType),
                  org.apache.spark.sql.types.StructField("label", org.apache.spark.sql.types.StringType)
                  ))
            )
            (baseParts, emptyGhostEdges)
            }




      val (_, timeSHINER) = timed("STEP 6 — Build sHINER input & write outputs") {
            val nodesOutPath    = s"$outputBaseDir/nodes_final_k${k}.parquet"
            val relsOutPath     = s"$outputBaseDir/relations_final_k${k}.parquet"
            val nodesOutPathCSV = s"$outputBaseDir/nodes_final_k${k}.csv"
            val relsOutPathCSV  = s"$outputBaseDir/relations_final_k${k}.csv"

            val (nodesFinalDF, relsFinalDF) = buildSHINERinput.build(nodesOrigDF, relsOrigDF, allAssignmentsDF, ghostEdgesDF)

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

            val edgeCountsByPart = relsForShiner.groupBy("partition").count().collect()
                  .map(r => r.getInt(0) -> r.getLong(1)).toMap
            val totalRealEdges = edgeCountsByPart.values.sum
            val idealRealEdgesPerPart = if (k > 0) totalRealEdges.toDouble / k else 0.0
            val maxRealEdges = if (edgeCountsByPart.nonEmpty) edgeCountsByPart.values.max else 0L
            val edgeImbalanceRatio = if (idealRealEdgesPerPart > 0) maxRealEdges / idealRealEdgesPerPart else 1.0

            println(f"[EDGE-BALANCE] k=$k totalRealEdges=$totalRealEdges idealPerPart=$idealRealEdgesPerPart%.0f " +
                  f"maxPartEdges=$maxRealEdges edgeImbalanceRatio=$edgeImbalanceRatio%.3f")

            val edgeBalanceFile = new File(vizStatsDir, s"edge_balance_k$k.csv")
            val ebPw = new PrintWriter(edgeBalanceFile, "UTF-8")
            try {
                  ebPw.println("partition,real_edge_count,ideal_edge_count,edge_imbalance_ratio")
                  for ((p, cnt) <- edgeCountsByPart.toSeq.sortBy(_._1))
                        ebPw.println(f"$p,$cnt,$idealRealEdgesPerPart%.0f,${cnt / idealRealEdgesPerPart}%.4f")
                  ebPw.println(f"TOTAL,$totalRealEdges,,$edgeImbalanceRatio%.4f")
            } finally ebPw.close()
            println(s"[EDGE-BALANCE] Written: ${edgeBalanceFile.getAbsolutePath}")

            nodesForShiner.write.mode("overwrite").partitionBy("partition").parquet(nodesOutPath)
            relsForShiner.write.mode("overwrite").partitionBy("partition").parquet(relsOutPath)

            nodesForShiner.write.mode("overwrite").partitionBy("partition")
                  .option("header", "true").option("quote", "\"").option("escape", "\"")
                  .csv(nodesOutPathCSV)

            relsForShiner.write.mode("overwrite").partitionBy("partition")
                  .option("header", "true").option("quote", "\"").option("escape", "\"")
                  .csv(relsOutPathCSV)

            println(s"[OK] SUCCESS: Partitioned sHINER input written to $outputBaseDir")
      }


      val (_, timeViz) = timed("STEP 7 — KaHIP Visualization") {
            KaHIPVisualizer.run(
                  scriptPath = s"${Try(conf.getString("projectRoot")).getOrElse(rootDir)}/scripts/plot_partitioning.py",
                  statsDir   = vizStatsDir,
                  plotsDir   = vizPlotsDir
            )
      }

      idMapCleanDF.unpersist()
      nodePartOutDF.unpersist()
      nodesWithPartFixed.unpersist()
      refinedNodesDF.unpersist()

      val totalTime        = (System.currentTimeMillis() - totalStart) / 1000.0
      val timeKaHIPPhases  = timeCoarsening + timeKaHIP + timeUncoarsening + timeRefinement
      val W = 58

      def row(label: String, secs: Double): String = "  %-36s  %8.2fs".format(label, secs)
      val sep = "  " + "-" * (W - 2)
      val bar = "=" * W

      println()
      println(bar)
      println("  TIMING SUMMARY  --  k = " + k)
      println(bar)

      println()
      println("  -- KaHIP ALGORITHM PHASES --")
      println(row("Coarsening",           timeCoarsening))
      println(row("Initial Partitioning", timeKaHIP))
      println(row("Uncoarsening",         timeUncoarsening))
      println(row("Refinement",           timeRefinement))
      println(sep)
      println(row("  KaHIP phases total", timeKaHIPPhases))

      println()
      println("  -- OTHER STEPS --")
      println(row("Load supernode weights",      timeWeights))
      println(row("Refine prep",                 timeRefinePrep))
      println(row("Ghost expansion (step 5.5)",  timeGhost))
      println(row("Build sHINER + write",        timeSHINER))
      println(row("Visualization",               timeViz))

      println()
      println("  -- PARTITION QUALITY --")
      println("  %-36s  %8d".format("Structural edge-weight cut", structuralCut))
      println("  %-36s  %7.2f%%".format("Global edge locality", globalLoc))
      println("  %-36s  %8.4f".format("Max balance ratio", maxBalPart))
      if (semTotal > 0) {
            println("  %-36s  %5d / %d  (%.1f%%)".format("Semantic pairs co-partitioned", semRespected, semTotal, semPct))
      }

      println()
      println(bar)
      println("  %-36s  %8.2fs".format(s"TOTAL  k=$k", totalTime))
      println(bar)
      println()

      spark.stop()
      }
}