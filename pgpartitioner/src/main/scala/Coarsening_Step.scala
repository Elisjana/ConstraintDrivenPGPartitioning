package pgpartitioner

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import com.typesafe.config.{Config, ConfigFactory}
import java.nio.file.{Files, Paths}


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

            val path =
                if (file.exists()) file
                else {
                    throw new RuntimeException(
                        s"application.conf not found in:\n  ${file.getAbsolutePath}\n"
                    )
                }

            println(s"Loading config from: ${path.getAbsolutePath}, exists=${path.exists()}")
            ConfigFactory.parseFile(path).resolve()
        }

        val rootDir         = conf.getString("paths.rootDir")
        val baseDir       = s"$rootDir/output/neo4jExport"

        val outSuperNodes = s"$baseDir/coarsened_nodes.parquet"
        val outSuperEdges = s"$baseDir/coarsened_edges.parquet"

        println(s"[COARSEN] Loading nodes from: $nodesParquetPath")
        println(s"[COARSEN] Loading relationships from: $relsParquetPath")


        val nodesDf = spark.read.parquet(nodesParquetPath)
        val relsDf  = spark.read.parquet(relsParquetPath)

        println("[COARSEN] Nodes schema:")
        nodesDf.printSchema()
        println("[COARSEN] Relationships schema:")
        relsDf.printSchema()


        // ------------------------------------------------------------------
        // 1) Mapping original nodes to Supernodes based on g_group_merged
        // ------------------------------------------------------------------
        val nodeToSuper = nodesDf
            .select(
                $"node_ID".as("nodeId"),
                $"g_group_merged".as("superNodeId"),
                $"labels"
            )

        val superNodesDf = nodeToSuper
            .groupBy($"superNodeId")
            .agg(
                count("*").as("numNodes"),
                collect_set($"labels").as("labelsSet")
            )

        println("[COARSEN] Supernodes (preview):")
        superNodesDf.show(10, truncate = false)


        // ------------------------------------------------------------------
        // 2) Coarsen edges: map src/dst to superNodeSrc/superNodeDst
        // ------------------------------------------------------------------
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
            .agg(
                count("*").as("weight")
        )

        println("[COARSEN] Coarsened edges (preview):")
        superEdgesDf.show(10, truncate = false)



        // ------------------------------------------------------------------
        // 3) Save outputs
        // ------------------------------------------------------------------
        superNodesDf.write.mode("overwrite").parquet(outSuperNodes)
        superEdgesDf.write.mode("overwrite").parquet(outSuperEdges)

        println(s"[COARSEN] Supernodes written to: $outSuperNodes")
        println(s"[COARSEN] Superedges written to: $outSuperEdges")
    }
}