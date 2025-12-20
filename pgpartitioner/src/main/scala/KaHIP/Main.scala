package pgpartitioner

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import com.typesafe.config.{Config, ConfigFactory}
import java.nio.file.{Files, Paths}


object MainPartitioner {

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


        // -----------------------------------------------------------
        // REFINEMENT STEP
        // -----------------------------------------------------------

        spark.stop()
        println("[MAIN] Partitioning pipeline finished.")
    }
}