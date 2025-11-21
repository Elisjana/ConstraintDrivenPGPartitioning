package exportModule

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import com.typesafe.config.{Config, ConfigFactory}
import java.nio.file.{Files, Paths}



object CsvToParquet {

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
        val outputDir       = s"$rootDir/output/neo4jExport"

        val nodesCsvPath     = s"$outputDir/nodes_annotated.csv"
        val relsCsvPath      = s"$outputDir/relations_annotated.csv"
        val nodesParquetPath = s"$outputDir/nodes_annotated.parquet"
        val relsParquetPath  = s"$outputDir/relations_annotated.parquet"

        val jsonConstraints  = s"$rootDir/JsonOutput/ldbc/v1/constraints.jsonl"
        val neo4jHome        = "/home/ymeralli/neo4j-community-4.4.12" 

        val appName  = conf.getString("sparkParquet.appName")
        val master  = conf.getString("sparkParquet.master")


        println(s"appName: $appName, master: $master")
        println(s"nodesCsvPath: $nodesCsvPath")
        println(s"relsCsvPath:  $relsCsvPath")
        println(s"nodesParquetPath: $nodesParquetPath")
        println(s"relsParquetPath:  $relsParquetPath")


        // -----------------------------------------------------------
        // Spark session
        // -----------------------------------------------------------

        val spark = SparkSession.builder()
            .appName(appName)
            .master(master)      
            .getOrCreate()

        spark.sparkContext.setLogLevel("WARN")


        // -----------------------------------------------------------
        // 1) NODES: CSV -> Parquet
        // -----------------------------------------------------------1
        val nodesDf = spark.read
            .option("header", "true")
            .option("inferSchema", "true")   
            .option("quote", "\"")
            .option("escape", "\"")
            .option("multiLine", "false")
            .csv(nodesCsvPath)

        println(s"[PARQUET] Nodes schema:")
        nodesDf.printSchema()

        nodesDf.write
            .mode("overwrite")
            .parquet(nodesParquetPath)

        println(s"[PARQUET] Nodes written to: $nodesParquetPath")


        // -----------------------------------------------------------
        // 2) RELATIONSHIPS: CSV -> Parquet
        // -----------------------------------------------------------
        val relsDf = spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .option("quote", "\"")
            .option("escape", "\"")
            .option("multiLine", "false")
            .csv(relsCsvPath)

        println(s"[PARQUET] Relationships schema:")
        relsDf.printSchema()

        relsDf.write
            .mode("overwrite")
            .parquet(relsParquetPath)


        // ------------------------------------------------------------------
        // 2) STATISTICS: CALCILATE NODES + RELATIONSHIPS WITHIN PARQUET FILE
        // ------------------------------------------------------------------
        val nodesCnt = spark.read.parquet(nodesParquetPath)
        val relsCnt  = spark.read.parquet(relsParquetPath)

        println("=== Nodes schema ===")
        nodesDf.printSchema()
        println(s"Nodes count = ${nodesDf.count()}")

        println("=== Relationships schema ===")
        relsDf.printSchema()
        println(s"Relationships count = ${relsDf.count()}")

        println(s"[PARQUET] Relationships written to: $relsParquetPath")

    
        spark.stop()
    }
}
