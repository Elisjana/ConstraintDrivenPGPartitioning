package pgpartitioner

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.storage.StorageLevel

import com.typesafe.config.{Config, ConfigFactory}
import java.nio.file.Paths
import java.io.{File, PrintWriter}

object Coarsening {

  def run(
      spark: SparkSession,
      nodesParquetPath: String,
      relsParquetPath: String,
      outBase: String,   
      k: Int,
      nodeIdCol: String  
  ): Unit = {

    import spark.implicits._

    /*val conf: Config = {
      val baseDir = Paths.get(System.getProperty("user.dir"))
      val file    = baseDir.getParent.resolve("conf/application.conf").toFile
      if (!file.exists())
        throw new RuntimeException(s"application.conf not found in:\n  ${file.getAbsolutePath}\n")
      println(s"Loading config from: ${file.getAbsolutePath}, exists=${file.exists()}")
      ConfigFactory.parseFile(file).resolve()
    }*/

    val conf: Config = {
        val config = ConfigFactory.load("application.conf").resolve()
        println("Loaded!") 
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

    println(s"[COARSEN] Loading nodes from: $nodesParquetPath")
    println(s"[COARSEN] Loading relationships from: $relsParquetPath")
    println(s"[COARSEN] Writing outputs under: $outBase")

    val nodesDf = spark.read.parquet(nodesParquetPath)
    val relsDf  = spark.read.parquet(relsParquetPath)

    /*val nodesDf = spark.read
      .option("mergeSchema", "false")
      .parquet(nodesParquetPath)

    val relsDf = spark.read
      .option("mergeSchema", "false")
      .parquet(relsParquetPath)*/



    println("[COARSEN] Nodes schema:")
    nodesDf.printSchema()
    println("[COARSEN] Relationships schema:")
    relsDf.printSchema()

    // ------------------------------------------------------------
    // STRICT semantic coarsening: NEVER split g_group_merged
    //    => preserves your semantic groups (gM) exactly
    // ------------------------------------------------------------
    val nodeToSuper = nodesDf
      .select(
        col(nodeIdCol).cast("long").as("node_ID"),
        col("g_group_merged").cast("string").as("sid"),
        col("labels")
      )
      .persist(StorageLevel.MEMORY_AND_DISK)

    println("[COARSEN] Top semantic supernodes (by size):")
    val debug = false
    if (debug) {
        nodeToSuper.groupBy($"sid").count().orderBy(desc("count")).limit(10).show(truncate = false)
    }

    // ------------------------------------------------------------
    // 1) Supernodes summary (size + labels)
    // ------------------------------------------------------------
    val superNodesBaseDf = nodeToSuper
      .groupBy($"sid")
      .agg(
        count(lit(1)).cast("long").as("numNodes"),
        collect_set($"labels").as("labelsSet")
      )
      .persist(StorageLevel.MEMORY_AND_DISK)

    // ------------------------------------------------------------
    // 2) Map edges to SUPEREDGES (directed)
    // NOTE: rels parquet uses src_ID / dst_ID
    // ------------------------------------------------------------
    
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
        spark.conf.set("spark.sql.shuffle.partitions", "64")  

        val nodeMap = nodeToSuper
        .select(col("node_ID").cast("long"), col("sid").cast("string"))
        .repartition(col("node_ID"))                      
        .persist(StorageLevel.MEMORY_AND_DISK)

        val relsPrepared = relsDf
        .select(col("src_ID").cast("long"), col("dst_ID").cast("long"), col("rel_Type"))
        .filter(col("src_ID").isNotNull && col("dst_ID").isNotNull)
        .persist(StorageLevel.MEMORY_AND_DISK)

        val superEdgesDf =
        relsPrepared
            .join(nodeMap.withColumnRenamed("node_ID","src_ID").withColumnRenamed("sid","srcSid"), Seq("src_ID"))
            .join(nodeMap.withColumnRenamed("node_ID","dst_ID").withColumnRenamed("sid","dstSid"), Seq("dst_ID"))
            .filter(col("srcSid") =!= col("dstSid"))
            .groupBy(col("srcSid"), col("dstSid"), col("rel_Type"))
            .agg(count(lit(1)).cast("long").as("weight"))
            .persist(StorageLevel.MEMORY_AND_DISK)


    // ------------------------------------------------------------
    // 3) Undirected coarsened graph for KaHIP
    // ------------------------------------------------------------
    val undirectedSuperEdgesDf =
      superEdgesDf
        .withColumn("u", least($"srcSid", $"dstSid"))
        .withColumn("v", greatest($"srcSid", $"dstSid"))
        .groupBy($"u", $"v")
        .agg(sum($"weight").cast("long").as("weight"))
        .persist(StorageLevel.MEMORY_AND_DISK)

        

    // ------------------------------------------------------------
    // 4) Build contiguous ids (sid -> vid) for KaHIP input
    //    (DataFrame-native; avoids RDD zipWithIndex)
    // ------------------------------------------------------------

    val sids: Array[String] =
        superNodesBaseDf
            .select(trim(col("sid")).as("sid"))
            .distinct()
            .as[String]
            .collect()
            .sorted

        val superIdMapDf =
        spark.createDataFrame(
            sids.zipWithIndex.map { case (sid, idx) => (sid, idx + 1) } 
        ).toDF("sid", "vid")
        .persist(StorageLevel.MEMORY_AND_DISK)

        val nVertices: Long = sids.length.toLong

        println(s"[NODES] ID mapping size: nVertices=$nVertices")
        println("[NODES] ID mapping preview:")
        superIdMapDf.show(10, truncate = false)



    val undirectedEdgesForKaHIP = undirectedSuperEdgesDf
      .join(superIdMapDf.withColumnRenamed("sid", "u"), Seq("u"))
      .withColumnRenamed("vid", "uId")
      .join(superIdMapDf.withColumnRenamed("sid", "v"), Seq("v"))
      .withColumnRenamed("vid", "vId")
      .select($"uId", $"vId", $"weight")
      .persist(StorageLevel.MEMORY_AND_DISK)

    println("[EDGES] Undirected edges for KaHIP preview:")
    undirectedEdgesForKaHIP.show(10, truncate = false)


    // ------------------------------------------------------------
    // 5) Vertex weights for KaHIP (balance by numNodes only)
    // ------------------------------------------------------------
    val vertexWeightsDf = superNodesBaseDf
      .select(col("sid"), col("numNodes").cast("long").as("vw"))
      .join(superIdMapDf, Seq("sid"), "inner")
      .select(col("vid").cast("long").as("vid"), col("vw"))
      .persist(StorageLevel.MEMORY_AND_DISK)


    // ------------------------------------------------------------
    // 6) Write METIS graph (fmt=11 : vertex + edge weights)
    // ------------------------------------------------------------
    val metisFile = new File(s"$outBase/coarsened.graph")
    metisFile.getParentFile.mkdirs()

    writeMetisGraphLarge(
      spark           = spark,
      edgesDf         = undirectedEdgesForKaHIP,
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
    // 7) Save outputs
    // ------------------------------------------------------------
    superNodesBaseDf.write.mode("overwrite").parquet(outSuperNodesParquet)
    superEdgesDf.write.mode("overwrite").parquet(outSuperEdgesParquet)
    undirectedEdgesForKaHIP.write.mode("overwrite").parquet(outUndirEdgesParquet)
    superIdMapDf.write.mode("overwrite").parquet(outIdMapParquet)

    println(s"[COARSEN] Supernodes parquet: $outSuperNodesParquet")
    println(s"[COARSEN] Superedges (directed) parquet: $outSuperEdgesParquet")
    println(s"[COARSEN] Supernodes json: $outSuperNodesJson")
    println(s"[COARSEN] Superedges (directed) json: $outSuperEdgesJson")
    println(s"[COARSEN] Undirected edges for KaHIP parquet: $outUndirEdgesParquet")
    println(s"[COARSEN] Supernode id map parquet: $outIdMapParquet")
    println(s"[METIS] Wrote: ${metisFile.getAbsolutePath}")

    nodeToSuper.unpersist()
    superNodesBaseDf.unpersist()
    superEdgesDf.unpersist()
    undirectedSuperEdgesDf.unpersist()
    undirectedEdgesForKaHIP.unpersist()
    superIdMapDf.unpersist()
    vertexWeightsDf.unpersist()
  }

  /**
    * Writes a METIS .graph file for an undirected edge list with:
    *  - 1-based contiguous vertex ids (1..n)
    *  - vertex weights + edge weights  => header fmt=11
    *
    * Expected schema of edgesDf:
    *   - uId: Long/Int (1..n)
    *   - vId: Long/Int (1..n)
    *   - weight: Long/Int
    *
    * vertexWeightsDf schema:
    *   - vid: Long (1..n)
    *   - vw:  Long
    *
    * METIS fmt=11 line for vertex i:
    *   vw  nbr1 ew1  nbr2 ew2 ...
    */



  /*def writeMetisGraphLarge(
      spark: SparkSession,
      edgesDf: DataFrame,
      vertexWeightsDf: DataFrame,
      nVertices: Long,
      outFile: File,
      shuffleParts: Int
  ): Unit = {
    import spark.implicits._

    require(nVertices > 0, s"nVertices must be > 0, got $nVertices")
    if (outFile.getParentFile != null && !outFile.getParentFile.exists()) outFile.getParentFile.mkdirs()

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

    val it = allV
      .join(vW, Seq("src"), "left")
      .join(adjLines, Seq("src"), "left")
      .na.fill(1L, Seq("vw"))
      .na.fill("", Seq("nbrLine"))
      .orderBy($"src".asc)
      .toLocalIterator()

    val pw = new PrintWriter(outFile)
    try {
      pw.println(s"$nVertices $mEdges 11 1")
      while (it.hasNext) {
        val r = it.next()
        val vw = r.getAs[Long]("vw")
        val nbrLine = r.getAs[String]("nbrLine")
        if (nbrLine.isEmpty) pw.println(s"$vw")
        else pw.println(s"$vw $nbrLine")
      }
    } finally {
      pw.close()
    }
    println(s"[METIS] Wrote METIS graph (vertex+edge weights) to: ${outFile.getAbsolutePath} (n=$nVertices, m=$mEdges)")
  }*/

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
    if (outFile.getParentFile != null && !outFile.getParentFile.exists()) outFile.getParentFile.mkdirs()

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

    // This collects the data safely into the Driver memory
    val rows = allV
      .join(vW, Seq("src"), "left")
      .join(adjLines, Seq("src"), "left")
      .na.fill(1L, Seq("vw"))
      .na.fill("", Seq("nbrLine"))
      .orderBy($"src".asc)
      .collect()

    val pw = new PrintWriter(outFile)
    try {
      // Header: nVertices mEdges fmt (11 = vertex weights + edge weights)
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