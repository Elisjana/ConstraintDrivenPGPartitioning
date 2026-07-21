package pgpartitioner

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.storage.StorageLevel

import com.typesafe.config.{Config, ConfigFactory}
import java.nio.file.Paths
import java.io.{File, PrintWriter}
import scala.util.Try



object Coarsening {

  def run(
      spark: SparkSession,
      nodesParquetPath: String,
      relsParquetPath: String,
      groupRelsParquetPath: String,
      outBase: String,
      k: Int,
      nodeIdCol: String

  ): Unit = {

      import spark.implicits._

      val conf: Config = {
          val config = ConfigFactory.load().resolve()
          println(s"[DEBUG] Loaded config; activeDataset=${config.getString("activeDataset")}")
          config
      }
    
      val rootDir = conf.getString("paths.rootDir")
      val outSuperNodesParquet = s"$outBase/coarsened_nodes_parquet"
      val outSuperEdgesParquet = s"$outBase/coarsened_edges_directed_parquet"
      val outSuperNodesJson    = s"$outBase/coarsened_nodes_json"
      val outSuperEdgesJson    = s"$outBase/coarsened_edges_directed_json"
      val outUndirEdgesParquet = s"$outBase/coarsened_edges_undirected_parquet"
      val outIdMapParquet      = s"$outBase/supernode_idmap_parquet"
      val outNodeSidMapParquet = s"$outBase/node_to_superid_parquet"

      println(s"[COARSEN] Loading nodes from:           $nodesParquetPath")
      println(s"[COARSEN] Loading relationships from:   $relsParquetPath")
      println(s"[COARSEN] Loading group relations from: $groupRelsParquetPath")
      println(s"[COARSEN] Writing outputs under:        $outBase")

      val nodesDf = spark.read.parquet(nodesParquetPath)
      val relsDf  = spark.read.parquet(relsParquetPath)

      println("[COARSEN] Nodes schema:")
      nodesDf.printSchema()
      println("[COARSEN] Relationships schema:")
      relsDf.printSchema()

  
      val nodeToSuper = nodesDf
          .select(
              col(nodeIdCol).cast("long").as("node_ID"),
              col("g_group_merged").cast("string").as("sid"),
              col("label")
          )
          .persist(StorageLevel.MEMORY_AND_DISK)
          

      println("[COARSEN] Top semantic supernodes (by size):")
      val debug = false
      if (debug) {
            nodeToSuper.groupBy($"sid").count().orderBy(desc("count")).limit(10).show(truncate = false)
      }

    val superNodesBaseDf = nodeToSuper
        .groupBy($"sid")
        .agg(
            count(lit(1)).cast("long").as("numNodes"),
            collect_set($"label").as("labelsSet")
        )
        .persist(StorageLevel.MEMORY_AND_DISK)

 
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
        spark.conf.set("spark.sql.shuffle.partitions", "64")  

        val nodeMap = nodeToSuper
        .select(col("node_ID").cast("long"), col("sid").cast("string"))
        .repartition(col("node_ID"))                      
        .persist(StorageLevel.MEMORY_AND_DISK)

      
        val constraintsPath = Try(conf.getString("paths.jsonConstraints")).getOrElse("")
        val lhsEdgeTypes: Set[String] = if (constraintsPath.isEmpty) Set.empty else {
              try {
                    val cDf = spark.read.json(constraintsPath)
                    cDf.select(explode(concat(col("lhs.edges"), col("rhs.edges"))).as("e"))
                          .select(col("e.label"))
                          .distinct()
                          .collect()
                          .flatMap(r => Option(r.getString(0)))
                          .toSet

              } catch { case e: Exception =>
                      println(s"[WARN] Could not load constraint edge types from $constraintsPath: ${e.getMessage}")
                      Set.empty[String]
              }
        }

        val lhsEdgeWeight = Try(conf.getLong("kahip.lhsEdgeWeight")).getOrElse(500L)
        println(s"[WEIGHT] constraintEdgeTypes (LHS+RHS)=$lhsEdgeTypes  edgeWeight=$lhsEdgeWeight")

        val relsPrepared = relsDf
            .select(col("src_ID").cast("long"), col("dst_ID").cast("long"), col("rel_Type"))
            .filter(col("src_ID").isNotNull && col("dst_ID").isNotNull)
            .withColumn("edgeWeight", when(col("rel_Type").isin(lhsEdgeTypes.toSeq: _*), lit(lhsEdgeWeight))
            .otherwise(lit(1L)))
            .persist(StorageLevel.MEMORY_AND_DISK)

        val superEdgesDf = relsPrepared
            .join(nodeMap.withColumnRenamed("node_ID","src_ID").withColumnRenamed("sid","srcSid"), Seq("src_ID"))
            .join(nodeMap.withColumnRenamed("node_ID","dst_ID").withColumnRenamed("sid","dstSid"), Seq("dst_ID"))
            .filter(col("srcSid") =!= col("dstSid"))
            .groupBy(col("srcSid"), col("dstSid"), col("rel_Type"))
            .agg(sum(col("edgeWeight")).cast("long").as("weight"))
            .persist(StorageLevel.MEMORY_AND_DISK)


    val undirectedSuperEdgesDf = superEdgesDf
            .withColumn("u", least($"srcSid", $"dstSid"))
            .withColumn("v", greatest($"srcSid", $"dstSid"))
            .groupBy($"u", $"v")
            .agg(sum($"weight").cast("long").as("weight"))
            .persist(StorageLevel.MEMORY_AND_DISK)

    val sids: Array[String] = superNodesBaseDf
            .select(trim(col("sid")).as("sid"))
            .distinct()
            .as[String]
            .collect()
            .sorted


    println(s"[CONTRACT] Loading semantic group relations from: $groupRelsParquetPath")
    val groupRelsDf = spark.read.parquet(groupRelsParquetPath)
        .select(
          concat(lit("gM:"), col("groupA")).as("u"),
          concat(lit("gM:"), col("groupB")).as("v")
      )
      .filter(col("u") =!= col("v"))
      .persist(StorageLevel.MEMORY_AND_DISK)


    val sidSet: Set[String] = sids.toSet
    val semPairsForContraction: Array[(String, String)] = groupRelsDf
          .as[(String, String)]
          .collect()
          .filter { case (a, b) => sidSet.contains(a) && sidSet.contains(b) }

   
    val sidSizeMap: Map[String, Long] = superNodesBaseDf
          .select(trim(col("sid")).as("sid"), col("numNodes").cast("long").as("numNodes"))
          .as[(String, Long)]
          .collect()
          .toMap



    val totalNumNodes: Long = sidSizeMap.values.sum
    val contractionTargetVertices = Try(conf.getInt("kahip.semanticContractionTargetVertices")).getOrElse(64)
    val contractionCap = Try(conf.getLong("kahip.semanticContractionCap")).getOrElse(math.max(1L, totalNumNodes / contractionTargetVertices))

    println(s"[CONTRACT] contractionCap=$contractionCap (totalNumNodes=$totalNumNodes, " + s"targetVertices=$contractionTargetVertices)")



    val ufParent = scala.collection.mutable.Map[String, String]()
    def ufFind(x: String): String = {
          if (!ufParent.contains(x)) ufParent(x) = x
          if (ufParent(x) != x) ufParent(x) = ufFind(ufParent(x))
          ufParent(x)
    }

    val currentSizes = scala.collection.mutable.Map(sidSizeMap.toSeq: _*)
    var blockedPairs = 0

    semPairsForContraction
      .sortBy { case (a, b) => sidSizeMap.getOrElse(a, 1L) + sidSizeMap.getOrElse(b, 1L) }
      .foreach { case (a, b) =>
            val ra = ufFind(a); val rb = ufFind(b)
            if (ra != rb) {
              val sa = currentSizes.getOrElse(ra, 1L)
              val sb = currentSizes.getOrElse(rb, 1L)
              if (sa + sb <= contractionCap) {
                ufParent(ra) = rb
                val merged = ufFind(ra)
                val gone   = if (merged == rb) ra else rb
                currentSizes(merged) = sa + sb
                currentSizes.remove(gone)
              } else {
                blockedPairs += 1
              }
            }
      }

    val sidToRoot: Map[String, String] = sids.map(s => s -> ufFind(s)).toMap
    val canonicalRoots: Array[String]  = sidToRoot.values.toSet.toArray.sorted
    val rootVidMap: Map[String, Long]  = canonicalRoots.zipWithIndex.map { case (root, idx) => root -> (idx + 1L) }.toMap
    val nVertices: Long = canonicalRoots.length.toLong

    println(s"[CONTRACT] ${sids.length} raw supernodes -> $nVertices contracted vertices " +
        s"(${semPairsForContraction.length - blockedPairs} pairs hard-merged via cap-aware union-find, " +
        s"$blockedPairs pairs blocked by contractionCap and left as fallback edges)")

  
    val superIdMapDf = spark.createDataFrame(
            sids.map(s => (s, rootVidMap(sidToRoot(s))))
      ).toDF("sid", "vid").persist(StorageLevel.MEMORY_AND_DISK)


    println(s"[NODES] ID mapping size: nVertices=$nVertices (raw sids=${sids.length})")
    println("[NODES] ID mapping preview:")
    superIdMapDf.show(10, truncate = false)

    val undirectedEdgesForKaHIP = undirectedSuperEdgesDf
          .join(superIdMapDf.withColumnRenamed("sid", "u"), Seq("u"))
          .withColumnRenamed("vid", "uId")
          .join(superIdMapDf.withColumnRenamed("sid", "v"), Seq("v"))
          .withColumnRenamed("vid", "vId")
          .filter(col("uId") =!= col("vId"))   
          .select($"uId", $"vId", $"weight")
          .persist(StorageLevel.MEMORY_AND_DISK)

    println("[EDGES] Undirected edges for KaHIP preview:")
    undirectedEdgesForKaHIP.show(10, truncate = false)

    

    val totalStructuralWeight: Long = undirectedSuperEdgesDf.agg(sum("weight").cast("long")).as[Long].first()
    val semanticEdgeWeightFloor      = Try(conf.getLong("kahip.semanticEdgeWeight")).getOrElse(1000000L)
    val semanticEdgeWeightMultiplier = Try(conf.getDouble("kahip.semanticEdgeWeightMultiplier")).getOrElse(3.0)
    
    val semanticEdgeWeight =
      if (blockedPairs > 0)
            math.max(semanticEdgeWeightFloor,
            math.ceil(totalStructuralWeight.toDouble / blockedPairs * semanticEdgeWeightMultiplier).toLong)
      else 
            semanticEdgeWeightFloor


    println(s"[SEMANTIC] semanticEdgeWeight=$semanticEdgeWeight (floor=$semanticEdgeWeightFloor, " +
          s"totalStructuralWeight=$totalStructuralWeight, blockedPairs=$blockedPairs, " +
          s"multiplier=$semanticEdgeWeightMultiplier)")


    val semanticPairsAllDf = groupRelsDf
          .join(superIdMapDf.withColumnRenamed("sid", "u").withColumnRenamed("vid", "uId"), Seq("u"), "inner")
          .join(superIdMapDf.withColumnRenamed("sid", "v").withColumnRenamed("vid", "vId"), Seq("v"), "inner")
          .select(
                least(col("uId"), col("vId")).cast("long").as("uId"),
                greatest(col("uId"), col("vId")).cast("long").as("vId")
          )
          .distinct()
          .persist(StorageLevel.MEMORY_AND_DISK)


    val semanticKaHIPEdgesDf = semanticPairsAllDf
          .filter(col("uId") =!= col("vId"))
          .withColumn("weight", lit(semanticEdgeWeight))

    val semanticPairsTotal      = semanticPairsAllDf.count()
    val semanticEdgeCount       = semanticKaHIPEdgesDf.count()

    val semanticContractedCount = semanticPairsTotal - semanticEdgeCount
    println(s"[SEMANTIC] $semanticPairsTotal semantic pairs total — " +
          s"$semanticContractedCount already co-located via hard contraction, " +
          s"$semanticEdgeCount left as fallback weighted edges")

    semanticKaHIPEdgesDf.show(10, truncate = false)

    val finalEdgesDf = undirectedEdgesForKaHIP
          .union(semanticKaHIPEdgesDf)
          .groupBy($"uId", $"vId")
          .agg(sum($"weight").cast("long").as("weight"))
          .persist(StorageLevel.MEMORY_AND_DISK)

    
    val semanticVidCsvPath = s"$outBase/semantic_vids.csv"
    new File(outBase).mkdirs()
    val semPw = new PrintWriter(new File(semanticVidCsvPath))
    try {
        semPw.println("uId,vId")
        semanticPairsAllDf
          .select(col("uId").cast("long"), col("vId").cast("long"))
          .collect()
          .foreach(r => semPw.println(s"${r.getLong(0)},${r.getLong(1)}"))
    } finally semPw.close()
    println(s"[SEMANTIC] Wrote $semanticPairsTotal semantic VID pairs to: $semanticVidCsvPath")

    val semanticEdgeWeightPath = s"$outBase/semantic_edge_weight.txt"
    val semWeightPw = new PrintWriter(new File(semanticEdgeWeightPath))
    try semWeightPw.println(semanticEdgeWeight) finally semWeightPw.close()
    println(s"[SEMANTIC] Wrote semanticEdgeWeight=$semanticEdgeWeight to: $semanticEdgeWeightPath")

    

    val vertexWeightsDf = superNodesBaseDf
          .select(col("sid"), col("numNodes").cast("long").as("vw"))
          .join(superIdMapDf, Seq("sid"), "inner")
          .groupBy(col("vid").cast("long").as("vid"))
          .agg(sum(col("vw")).cast("long").as("vw"))
          .persist(StorageLevel.MEMORY_AND_DISK)


    // ------------------------------------------------------------
    // Write METIS graph (vertex + edge weights)
    // ------------------------------------------------------------
    val metisFile = new File(s"$outBase/coarsened.graph")
    metisFile.getParentFile.mkdirs()

    writeMetisGraphLarge(
        spark           = spark,
        edgesDf         = finalEdgesDf,
        vertexWeightsDf = vertexWeightsDf,
        nVertices       = nVertices,
        outFile         = metisFile,
        shuffleParts    = 200
    )

    // ------------------------------------------------------------
    // Save node_ID -> sid mapping for refinement/uncoarsening
    // ------------------------------------------------------------
    nodeToSuper
        .select(col("node_ID").cast("long").as("node_ID"), col("sid").cast("string").as("sid"))
        .dropDuplicates("node_ID")
        .write.mode("overwrite").parquet(outNodeSidMapParquet)

    println(s"[COARSEN] node->sid map parquet: $outNodeSidMapParquet")




    // ------------------------------------------------------------
    // Save outputs
    // ------------------------------------------------------------
    superNodesBaseDf.write.mode("overwrite").parquet(outSuperNodesParquet)
    superEdgesDf.write.mode("overwrite").parquet(outSuperEdgesParquet)
    undirectedEdgesForKaHIP.write.mode("overwrite").parquet(outUndirEdgesParquet)
    superIdMapDf.write.mode("overwrite").parquet(outIdMapParquet)

    println(s"[COARSEN] Supernodes parquet:                  $outSuperNodesParquet")
    println(s"[COARSEN] Superedges (directed) parquet:       $outSuperEdgesParquet")
    println(s"[COARSEN] Undirected edges for KaHIP parquet:  $outUndirEdgesParquet")
    println(s"[COARSEN] Supernode id map parquet:            $outIdMapParquet")
    println(s"[METIS] Wrote: ${metisFile.getAbsolutePath}")

    nodeToSuper.unpersist()
    superNodesBaseDf.unpersist()
    superEdgesDf.unpersist()
    undirectedSuperEdgesDf.unpersist()
    groupRelsDf.unpersist()
    semanticPairsAllDf.unpersist()
    undirectedEdgesForKaHIP.unpersist()
    finalEdgesDf.unpersist()
    superIdMapDf.unpersist()
    vertexWeightsDf.unpersist()
  }


  def writeMetisGraphLarge(
        spark: SparkSession,
        edgesDf: DataFrame,
        vertexWeightsDf: DataFrame,
        nVertices: Long,
        outFile: File,
        shuffleParts: Int

  ): Unit = {
      import spark.implicits._

      require(nVertices > 0, s"nVertices must be > 0, got $nVertices")
      
      if (outFile.getParentFile != null && !outFile.getParentFile.exists()) 
            outFile.getParentFile.mkdirs()

      spark.conf.set("spark.sql.shuffle.partitions", shuffleParts.toString)

      val cleanEdges = edgesDf
      .select(
            col("uId").cast("long").as("u"),
            col("vId").cast("long").as("v"),
            col("weight").cast("long").as("w")
      )
      .filter($"u".between(1L, nVertices) && $"v".between(1L, nVertices))
      .filter($"u" =!= $"v")
      .withColumn("a", least($"u", $"v"))
      .withColumn("b", greatest($"u", $"v"))
      .groupBy($"a", $"b")
      .agg(sum($"w").cast("long").as("w"))
      .select($"a".as("u"), $"b".as("v"), $"w")

      val mEdges = cleanEdges.count()

      val adjPairs = cleanEdges.select($"u".as("src"), $"v".as("nbr"), $"w")
            .union(cleanEdges.select($"v".as("src"), $"u".as("nbr"), $"w"))

      val summed = adjPairs
            .groupBy($"src", $"nbr")
            .agg(sum($"w").as("w"))

      val adjLines = summed
            .groupBy($"src")
            .agg(sort_array(collect_list(struct($"nbr", $"w"))).as("pairs"))
            .select(
                  $"src".cast("long").as("src"),
                  expr("concat_ws(' ', transform(pairs, x -> concat(x.nbr, ' ', x.w)))").as("nbrLine")
            )

      val vW = vertexWeightsDf
            .select(col("vid").cast("long").as("src"), col("vw").cast("long").as("vw"))
            .dropDuplicates("src")

      val allV = spark.range(1L, nVertices + 1L).toDF("src")
      val rows = allV
            .join(vW, Seq("src"), "left")
            .join(adjLines, Seq("src"), "left")
            .na.fill(1L, Seq("vw"))
            .na.fill("", Seq("nbrLine"))
            .orderBy($"src".asc)
            .collect()

      val pw = new PrintWriter(outFile)
      try {
            pw.println(s"$nVertices $mEdges 11")
            
            rows.foreach { r =>
                  val vw = r.getAs[Long]("vw")
                  val nbrLine = r.getAs[String]("nbrLine")
                  if (nbrLine == null || nbrLine.trim.isEmpty) {
                  pw.println(s"$vw")
                  } else {
                  pw.println(s"$vw $nbrLine")
                  }
            }
      } finally {
            pw.close()
      }

      println(s"[METIS] Wrote METIS graph to: ${outFile.getAbsolutePath} (n=$nVertices, m=$mEdges)")
      }

}