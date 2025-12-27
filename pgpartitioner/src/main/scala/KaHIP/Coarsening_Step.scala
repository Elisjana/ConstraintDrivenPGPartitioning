package pgpartitioner

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import com.typesafe.config.{Config, ConfigFactory}
import java.nio.file.Paths
import java.io.{File, PrintWriter}



object Coarsening {

    def run(
        spark: SparkSession,
        nodesParquetPath: String,
        relsParquetPath: String,
        outBase: String
    ): Unit = {

        import spark.implicits._

        val conf: Config = {
            val baseDir = Paths.get(System.getProperty("user.dir"))
            val file    = baseDir.getParent.resolve("conf/application.conf").toFile
            if (!file.exists()) {
                throw new RuntimeException(s"application.conf not found in:\n  ${file.getAbsolutePath}\n")
            }
            println(s"Loading config from: ${file.getAbsolutePath}, exists=${file.exists()}")
            ConfigFactory.parseFile(file).resolve()
        }

        val rootDir = conf.getString("paths.rootDir")
        val baseDir = s"$rootDir/output/neo4jExport"

    
        val outSuperNodesParquet = s"$baseDir/coarsened_nodes_parquet"
        val outSuperEdgesParquet = s"$baseDir/coarsened_edges_directed_parquet"

        val outSuperNodesJson    = s"$baseDir/coarsened_nodes_json"
        val outSuperEdgesJson    = s"$baseDir/coarsened_edges_directed_json"

        val outUndirEdgesParquet = s"$baseDir/coarsened_edges_undirected_parquet"
        val outIdMapParquet      = s"$baseDir/supernode_idmap_parquet"

        println(s"[COARSEN] Loading nodes from: $nodesParquetPath")
        println(s"[COARSEN] Loading relationships from: $relsParquetPath")

        val nodesDf = spark.read.parquet(nodesParquetPath)
        val relsDf  = spark.read.parquet(relsParquetPath)

        println("[COARSEN] Nodes schema:")
        nodesDf.printSchema()
        println("[COARSEN] Relationships schema:")
        relsDf.printSchema()


        // ------------------------------------------------------------
        // 1) Map original nodes -> supernodes
        // ------------------------------------------------------------
        val nodeToSuper = nodesDf.select(
            $"node_ID".as("nodeId"),
            $"g_group_merged".as("superNodeId"),
            $"labels"
        )


        // ------------------------------------------------------------
        // 2) Supernodes summary (size + labels)
        // ------------------------------------------------------------
        val superNodesBaseDf = nodeToSuper
            .groupBy($"superNodeId")
            .agg(
                count("*").as("numNodes"),
                collect_set($"labels").as("labelsSet") 
            )


        // ------------------------------------------------------------
        // 3) Map edges to SUPEREDGES
        // ------------------------------------------------------------
        val srcMap = nodeToSuper
            .withColumnRenamed("nodeId", "src_ID")
            .withColumnRenamed("superNodeId", "srcSuper")

        val dstMap = nodeToSuper
            .withColumnRenamed("nodeId", "dst_ID")
            .withColumnRenamed("superNodeId", "dstSuper")

        val relsWithSuper = relsDf
            .join(srcMap, Seq("src_ID"))
            .join(dstMap, Seq("dst_ID"))

        val relsFiltered = relsWithSuper.filter($"srcSuper" =!= $"dstSuper")

        val superEdgesDf = relsFiltered
            .groupBy($"srcSuper", $"dstSuper", $"rel_Type")
            .agg(count("*").cast("long").as("weight"))

        println("[COARSEN] Coarsened directed edges (preview):")
        superEdgesDf.show(10, truncate = false)


        // ------------------------------------------------------------------------------------
        // 4) Create an undirected coarsened graph for multi-level partitioning (e.g., KaHIP)
        // ------------------------------------------------------------------------------------
        val undirectedSuperEdgesDf =
            superEdgesDf
                .filter($"srcSuper".isNotNull && $"dstSuper".isNotNull)
                .withColumn("u", least($"srcSuper", $"dstSuper"))
                .withColumn("v", greatest($"srcSuper", $"dstSuper"))
                .groupBy($"u", $"v")
                .agg(sum($"weight").cast("long").as("weight"))  


        // ------------------------------------------------------------
        // 5) degWeight from undirected edges
        // ------------------------------------------------------------
        val degreeWeightsDf =
            undirectedSuperEdgesDf
                .select($"u".as("superNodeId"), $"weight")
                .union(undirectedSuperEdgesDf.select($"v".as("superNodeId"), $"weight"))
                .groupBy($"superNodeId")
                .agg(sum($"weight").cast("long").as("degWeight"))



        // ------------------------------------------------------------
        // 6) Option 3: nodeWeight = numNodes + degWeight
        // ------------------------------------------------------------
        val superNodesDf =
            superNodesBaseDf
                .join(degreeWeightsDf, Seq("superNodeId"), "left")
                .na.fill(0L, Seq("degWeight"))
                .withColumn("nodeWeight", ($"numNodes".cast("long") + $"degWeight").cast("long"))

        println("[COARSEN] Supernodes (preview):")
        superNodesDf.show(10, truncate = false)



        // ------------------------------------------------------------------------------------------------------------
        // 7) Build contiguous ids (sid -> vid) appropriate for KAHIP input - Remove window gloabal warnings/errors
        // ------------------------------------------------------------------------------------------------------------
        val sidDf = superNodesDf.select($"superNodeId".as("sid")).distinct()
        val sidRdd = sidDf
            .orderBy($"sid")
            .rdd
            .map(row => row.get(0).toString)   

        val sidVidRdd = sidRdd.zipWithIndex().map { 
            case (sid, idx) => (sid, idx + 1L) 
        }

        val superIdMapDf = spark.createDataFrame(sidVidRdd).toDF("sid", "vid")
        superIdMapDf.cache()         
        val nVertices = superIdMapDf.count()  

        val undirectedEdgesForKaHIP = undirectedSuperEdgesDf
                .join(superIdMapDf.withColumnRenamed("sid", "u"), Seq("u"))
                .withColumnRenamed("vid", "uId")
                .join(superIdMapDf.withColumnRenamed("sid", "v"), Seq("v"))
                .withColumnRenamed("vid", "vId")
                .select($"uId", $"vId", $"weight")


        println("[NODES] ID mapping preview:")
        superIdMapDf.show(10, truncate = false)

        println("[EDGES] Undirected edges for KaHIP preview:")
        undirectedEdgesForKaHIP.show(10, truncate = false)

        
        val metisFile = new File(s"$rootDir/data/coarsened.graph") 
        metisFile.getParentFile.mkdirs()  
            writeMetisGraphLarge(
                spark = spark,
                edgesDf = undirectedEdgesForKaHIP,
                nVertices = nVertices,
                outFile = metisFile,
                weighted = true
        )



        // ------------------------------------------------------------
        // 8) Save outputs
        // ------------------------------------------------------------
        superNodesDf.write.mode("overwrite").parquet(outSuperNodesParquet)
        superEdgesDf.write.mode("overwrite").parquet(outSuperEdgesParquet)
        superNodesDf.write.mode("overwrite").json(outSuperNodesJson)
        superEdgesDf.write.mode("overwrite").json(outSuperEdgesJson)

        undirectedEdgesForKaHIP.write.mode("overwrite").parquet(outUndirEdgesParquet)
        superIdMapDf.write.mode("overwrite").parquet(outIdMapParquet)

        println(s"[COARSEN] Supernodes parquet: $outSuperNodesParquet")
        println(s"[COARSEN] Superedges (directed) parquet: $outSuperEdgesParquet")
        println(s"[COARSEN] Supernodes json: $outSuperNodesJson")
        println(s"[COARSEN] Superedges (directed) json: $outSuperEdgesJson")
        println(s"[COARSEN] Undirected edges for KaHIP parquet: $outUndirEdgesParquet")
        println(s"[COARSEN] Supernode id map parquet: $outIdMapParquet")
    }


    /**
     * Writes METIS .graph file from an undirected edge list with 1-based contiguous vertex ids.
     *
     * Expected schema of edgesDf:
     *   - uId: Long/Int (1..n)
     *   - vId: Long/Int (1..n)
     *   - weight: Long/Int (optional, used only if weighted=true)
     *
     * METIS format:
     *   first line: "n m" or "n m 1" (if weighted)
     *   next n lines: adjacency list for vertex i (1-based)
     */

    def writeMetisGraphLarge(
        spark: SparkSession,
        edgesDf: DataFrame,
        nVertices: Long,
        outFile: File,
        weighted: Boolean

    ): Unit = {
        import spark.implicits._

        require(nVertices > 0, s"nVertices must be > 0, got $nVertices")
        if (outFile.getParentFile != null && !outFile.getParentFile.exists()) {
            outFile.getParentFile.mkdirs()
        }
      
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
        val adjPairs = cleanEdges.select($"u".as("src"), $"v".as("nbr"), $"w") union
                cleanEdges.select($"v".as("src"), $"u".as("nbr"), $"w")

        val adjLines =
            if (!weighted) {
                adjPairs
                    .groupBy($"src")
                    .agg(sort_array(collect_set($"nbr")).as("nbrs"))
                    .select($"src", concat_ws(" ", $"nbrs").as("line"))
            } else {
         
                val summed = adjPairs
                    .groupBy($"src", $"nbr")
                    .agg(sum($"w").as("w"))

                summed
                    .groupBy($"src")
                    .agg(sort_array(collect_list(struct($"nbr", $"w"))).as("pairs"))
                    .select(
                        $"src",
                        expr("concat_ws(' ', transform(pairs, x -> concat(x.nbr, ' ', x.w)))").as("line")
                    )
            }

        val it = adjLines
            .orderBy($"src".asc)   
            .select($"src".cast("long"), $"line")
            .toLocalIterator()

        val pw = new PrintWriter(outFile)
        try {

            if (!weighted) pw.println(s"$nVertices $mEdges")
            else pw.println(s"$nVertices $mEdges 1")
      
            var currentVertex = 1L
            var hasRow = it.hasNext
            var rowSrc: Long = -1L
            var rowLine: String = ""

            if (hasRow) {
                val r = it.next()
                rowSrc = r.getLong(0)
                rowLine = if (r.isNullAt(1)) "" else r.getString(1)
            }

            while (currentVertex <= nVertices) {
                if (hasRow && rowSrc == currentVertex) {
                    pw.println(rowLine)
                    currentVertex += 1L

                    hasRow = it.hasNext
                    if (hasRow) {
                    val r2 = it.next()
                    rowSrc = r2.getLong(0)
                    rowLine = if (r2.isNullAt(1)) "" else r2.getString(1)
                    }
                } else {
                    pw.println("")
                    currentVertex += 1L
                }
            }
            
        } finally {
            pw.close()
        }

        println(s"[METIS] Wrote METIS graph (streaming) to: ${outFile.getAbsolutePath} (n=$nVertices, m=$mEdges, weighted=$weighted)")
    }

}