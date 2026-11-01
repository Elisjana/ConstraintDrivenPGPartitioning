package partitioningModule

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
      val sparkOutBase = if (conf.hasPath("paths.distributedIntermediateDir")) conf.getString("paths.distributedIntermediateDir") else outBase
      val outSuperNodesParquet = s"$sparkOutBase/coarsened_nodes_parquet"
      val outSuperEdgesParquet = s"$sparkOutBase/coarsened_edges_directed_parquet"
      val outSuperNodesJson    = s"$outBase/coarsened_nodes_json"
      val outSuperEdgesJson    = s"$outBase/coarsened_edges_directed_json"
      val outUndirEdgesParquet = s"$sparkOutBase/coarsened_edges_undirected_parquet"
      val outIdMapParquet      = s"$sparkOutBase/supernode_idmap_parquet"
      val outNodeSidMapParquet = s"$sparkOutBase/node_to_superid_parquet"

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
        val constraintsPathLocal = if (constraintsPath.isEmpty) "" else s"file://$constraintsPath"
        val lhsEdgeTypes: Set[String] = if (constraintsPath.isEmpty) Set.empty else {
              try {
                    val cDf = spark.read.json(constraintsPathLocal)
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

        val matchMode = Try(conf.getString("kahip.coarseningMode")).getOrElse("semantic") == "match"
        if (matchMode) require(relsDf.columns.contains("matchWeight"),
              "kahip.coarseningMode=match needs relations_annotated.matchWeight (annotation.mode=match)")
        println(s"[WEIGHT] coarseningMode=${if (matchMode) "match (per-edge matchWeight)" else "semantic (per-type weight)"}")

        val relsPrepared = relsDf
            .select(col("src_ID").cast("long"), col("dst_ID").cast("long"), col("rel_Type"),
                    (if (matchMode) col("matchWeight").cast("long") else lit(null).cast("long")).as("matchWeight"))
            .filter(col("src_ID").isNotNull && col("dst_ID").isNotNull)
            .withColumn("edgeWeight",
                  if (matchMode) col("matchWeight")
                  else when(col("rel_Type").isin(lhsEdgeTypes.toSeq: _*), lit(lhsEdgeWeight)).otherwise(lit(1L)))
            .drop("matchWeight")
            .persist(StorageLevel.MEMORY_AND_DISK)

        val totalRawNodesForAlpha = nodesDf.count()
        val totalRawEdgesForAlpha = relsPrepared.count()
        val edgeWeightAlpha = Try(conf.getDouble("kahip.edgeWeightAlpha")).getOrElse {
              if (totalRawEdgesForAlpha > 0) totalRawNodesForAlpha.toDouble / totalRawEdgesForAlpha.toDouble else 1.0
        }
        println(s"[WEIGHT] edgeWeightAlpha=$edgeWeightAlpha (dynamic = totalNodes/totalEdges = " +
              s"$totalRawNodesForAlpha/$totalRawEdgesForAlpha; balance weight = numNodes + alpha * numEdges)")

        val nodeDegreeDf = relsPrepared
            .select(col("src_ID").as("node_ID"))
            .union(relsPrepared.select(col("dst_ID").as("node_ID")))
            .groupBy(col("node_ID"))
            .agg(count(lit(1)).cast("long").as("deg"))

        val sidEdgeDegreeDf = nodeMap
            .join(nodeDegreeDf, Seq("node_ID"), "left")
            .na.fill(0L, Seq("deg"))
            .groupBy(col("sid"))
            .agg(sum(col("deg")).cast("long").as("numEdges"))
            .persist(StorageLevel.MEMORY_AND_DISK)

        val superNodesWeightedDf = superNodesBaseDf
            .join(sidEdgeDegreeDf, Seq("sid"), "left")
            .na.fill(0L, Seq("numEdges"))
            .withColumn("weight", (col("numNodes") + lit(edgeWeightAlpha) * col("numEdges")).cast("long"))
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

   
    val sidWeightMap: Map[String, Long] = superNodesWeightedDf
          .select(trim(col("sid")).as("sid"), col("weight").cast("long").as("weight"))
          .as[(String, Long)]
          .collect()
          .toMap



    val totalWeight: Long = sidWeightMap.values.sum
    val contractionTargetVertices = Try(conf.getInt("kahip.semanticContractionTargetVertices")).getOrElse(64)
    val contractionCap = Try(conf.getLong("kahip.semanticContractionCap")).getOrElse(math.max(1L, totalWeight / contractionTargetVertices))

    println(s"[CONTRACT] contractionCap=$contractionCap (totalWeight=$totalWeight, " + s"targetVertices=$contractionTargetVertices)")



    val ufParent = scala.collection.mutable.Map[String, String]()
    def ufFind(x: String): String = {
          if (!ufParent.contains(x)) ufParent(x) = x
          if (ufParent(x) != x) ufParent(x) = ufFind(ufParent(x))
          ufParent(x)
    }

    val currentSizes = scala.collection.mutable.Map(sidWeightMap.toSeq: _*)
    var blockedPairs = 0

    semPairsForContraction
      .sortBy { case (a, b) => sidWeightMap.getOrElse(a, 1L) + sidWeightMap.getOrElse(b, 1L) }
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

    val finalEdgesUnscaled = undirectedEdgesForKaHIP
          .union(semanticKaHIPEdgesDf)
          .groupBy($"uId", $"vId")
          .agg(sum($"weight").cast("long").as("weight"))

    val finalEdgesDf = (if (matchMode) {
          val totalAdj = finalEdgesUnscaled.agg(sum($"weight")).first().getLong(0) * 2
          val limit = (Int.MaxValue / 2).toLong
          if (totalAdj <= limit) finalEdgesUnscaled
          else {
                val m = finalEdgesUnscaled.count()
                val scale = (limit - 2 * m).toDouble / (totalAdj - 2 * m).toDouble
                println(f"[WEIGHT] match mode: scaling superedge weights by $scale%.6f for 32-bit KaHIP (total $totalAdj)")
                finalEdgesUnscaled.withColumn("weight", (lit(1L) + floor(($"weight" - 1) * lit(scale))).cast("long"))
          }
    } else finalEdgesUnscaled).persist(StorageLevel.MEMORY_AND_DISK)

    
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

    

    val vertexWeightsDf = superNodesWeightedDf
          .select(col("sid"), col("weight").cast("long").as("vw"))
          .join(superIdMapDf, Seq("sid"), "inner")
          .groupBy(col("vid").cast("long").as("vid"))
          .agg(sum(col("vw")).cast("long").as("vw"))
          .persist(StorageLevel.MEMORY_AND_DISK)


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

    nodeToSuper
        .select(col("node_ID").cast("long").as("node_ID"), col("sid").cast("string").as("sid"))
        .dropDuplicates("node_ID")
        .write.mode("overwrite").parquet(outNodeSidMapParquet)

    println(s"[COARSEN] node->sid map parquet: $outNodeSidMapParquet")




    superNodesWeightedDf.write.mode("overwrite").parquet(outSuperNodesParquet)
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