package pgpartitioner

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import com.typesafe.config.{Config, ConfigFactory}
import java.nio.file.{Files, Paths}
import java.io.File
import scala.io.Source
import pgpartitioner.Uncoarsening.{uncoarsenAndWrite => gmToSV}
import java.io.{File, PrintWriter}


object MainPartitioner {

    private def writeArray(a: Array[Int], out: File): Unit = {
        if (out.getParentFile != null && !out.getParentFile.exists()) out.getParentFile.mkdirs()
        val pw = new PrintWriter(out)
        try a.foreach(pw.println) finally pw.close()
    }

    def main(args: Array[String]): Unit = {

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
        val nodesParquetPath = s"$baseDir/nodes_annotated.parquet"
        val relsParquetPath  = s"$baseDir/relations_annotated.parquet"
        val outBase          = s"$baseDir/coarsening.parquet"

        println(s"nodesParquetPath: $nodesParquetPath")
        println(s"relsParquetPath:  $relsParquetPath")


        // -----------------------------------------------------------
        // SPARK SESSION
        // -----------------------------------------------------------
        val spark = SparkSession.builder()
            .appName("ConstraintDrivenPGPartitioning - MainPartitioner")
            .master("local[*]")                
            .getOrCreate()

        import spark.implicits._

        spark.sparkContext.setLogLevel("WARN")

        
        // -----------------------------------------------------------
        // COARSENING STEP
        // -----------------------------------------------------------
        Coarsening.run(
            spark           = spark,
            nodesParquetPath = nodesParquetPath,
            relsParquetPath  = relsParquetPath,
            outBase          = outBase
        )


        // -----------------------------------------------------------
        // INITIAL PARTITIONING STEP
        // -----------------------------------------------------------

        val kaffpaPath  = new File(s"$rootDir/tools/kahip/deploy/kaffpa")
        val checkerPath = new File(s"$rootDir/tools/kahip/deploy/graph_checker")

        val kahipCfg = KaHIPConfig(
            kaffpa = kaffpaPath,
            graphChecker = if (checkerPath.exists()) Some(checkerPath) else None,
            preconfiguration = "ssocial",
            k = 4,
            seed = 42
        )

        val graphFile = new File(s"$rootDir/data/coarsened.graph")
        val outPart   = new File(s"$rootDir/data/coarsened.part")
        val workDir   = new File(rootDir)

        val assignment: Array[Int] = KaHIPRunner.run(kahipCfg, graphFile, outPart, workDir)

        println(s"[KaHIP] Done. Wrote: ${outPart.getAbsolutePath}")
        println(s"[KaHIP] Assignments: ${assignment.length} vertices")



        // -----------------------------------------------------------
        // UNCOARSENING STEP
        // -----------------------------------------------------------
        import spark.implicits._
        import org.apache.spark.sql.functions._

        val nodesDF = spark.read.parquet(nodesParquetPath)
        .select(
            col("node_ID").cast("long").as("node_ID"),
            col("g_group_merged").cast("string").as("sid")
        )

        val idMapPath = s"$baseDir/supernode_idmap_parquet"
        val idMapDF = spark.read.parquet(idMapPath)
        .select(
            col("sid").cast("string").as("sid"),
            col("vid").cast("int").as("vid")          
        )
        .dropDuplicates("sid")                       


        val bcPart = spark.sparkContext.broadcast(assignment)
        val nodeAssignmentDF =
        nodesDF
            .join(idMapDF, Seq("sid"), "left")
            .withColumn("partition", when(col("vid").isNull, lit(-1)) 
                .otherwise {
                    val vid0 = col("vid") - lit(1)
                    vid0
                }
            )
            .select("node_ID", "vid", "partition")


        val nodePartOutDF = nodeAssignmentDF.mapPartitions { it =>
            val part = bcPart.value
            it.map { row =>
                    val nodeId = row.getAs[Long]("node_ID")
                    val vidOpt = Option(row.getAs[Integer]("vid"))
                    val p =
                    vidOpt match {
                        case None => -1
                        case Some(vid1) =>
                        val idx = vid1 - 1
                        if (idx < 0 || idx >= part.length) -1 else part(idx)
                    }
                    (nodeId, p)
                }
            }
            .toDF("node_ID", "partition")

        
        val uncoarsenedDir = s"$rootDir/data/uncoarsened.part.dir"
        val uncoarsenedOut = new File(s"$rootDir/data/uncoarsened.part")
        nodePartOutDF
            .orderBy(col("node_ID"))
            .select(col("partition").cast("string"))
            .write.mode("overwrite")
            .text(uncoarsenedDir)
       

        import java.nio.file.{Files, Paths, StandardCopyOption}
        val partFile = new File(uncoarsenedDir).listFiles()
            .find(f => f.getName.startsWith("part-") && f.getName.endsWith(".txt"))
            .getOrElse(throw new RuntimeException(s"No part-*.txt found in $uncoarsenedDir"))

        Files.move(
            partFile.toPath,
            uncoarsenedOut.toPath,
            StandardCopyOption.REPLACE_EXISTING
        )
        println(s"[UNCOARSENING] Done. Wrote: ${uncoarsenedOut.getAbsolutePath}")


        /*val outDir = s"$rootDir/data/uncoarsened.part.dir"
            nodePartDF
                .orderBy(col("node_ID"))
                .select(col("part").cast("string"))
                .write.mode("overwrite")
                .text(outDir)

         val outSingle = s"$rootDir/data/uncoarsened.part"
            nodePartDF
                .orderBy(col("node_ID"))
                .select(col("part").cast("string"))
                .coalesce(1)
                .write.mode("overwrite")
                .text(outSingle)

            println(s"[UNCOARSENING] Wrote single-file output (as a folder) to: $outSingle")
        */



        // -----------------------------------------------------------
        // REFINEMENT STEP
        // -----------------------------------------------------------

        val nodesWithPart = spark.read.parquet(nodesParquetPath)   
        val rels = spark.read.parquet(relsParquetPath)            

        val refinedNodesDF = RefinementSpark.refineByGroups(
            spark = spark,
            nodesDF = nodesWithPart,
            relsDF = rels,
            cfg = RefinementSpark.Config(k = kahipCfg.k, maxIters = 10, maxMovesPerIter = 2000),
            nodeIdCol = "node_ID",
            groupCol  = "g_group_merged",
            partCol   = "partition",
            srcCol    = "uId",       
            dstCol    = "vId",
            weightColOpt = Some("weight") 
        )

        refinedNodesDF.write.mode("overwrite").parquet(s"$rootDir/data/refinement.parquet")

        spark.stop()
        println("[MAIN] Partitioning pipeline- Refinement finished.")
    }
}