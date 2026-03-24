package exportModule

import org.neo4j.driver.{AuthTokens, GraphDatabase, SessionConfig}
import com.typesafe.config.{Config, ConfigFactory}
import org.apache.spark.sql.SparkSession
import java.io.File

object MainExport {

    def main(args: Array[String]): Unit = {

        val conf: Config = {
            val baseDir = System.getProperty("user.dir")
            val file    = new File(baseDir + "/../conf/application.conf")
            println(s"[INFO] Loading config from: ${file.getAbsolutePath}")
            if (!file.exists()) {
                throw new RuntimeException(s"Config file NOT FOUND at ${file.getAbsolutePath}")
            }
            ConfigFactory.parseFile(file).resolve()
        }

        val uri  = conf.getString("neo4j.uri")
        val db   = conf.getString("neo4j.db")
        val user = conf.getString("neo4j.user")
        val pass = conf.getString("neo4j.pass")

        val outDir = if (args.nonEmpty) args(0) else conf.getString("paths.outputDir")
        val appName = conf.getString("sparkParquet.appName")
        val master  = conf.getString("sparkParquet.master")


        val driver = GraphDatabase.driver(uri, AuthTokens.basic(user, pass))
        try {
            val session = driver.session(SessionConfig.forDatabase(db))
            try {
                println(s"[EXPORT] Connecting to Neo4j at $uri...")
                session.run("RETURN 1").consume()
                println("[EXPORT] Connected OK.\n")

                new File(outDir).mkdirs()

                val nodesFile = s"$outDir/nodes_annotated.csv"
                val relsFile  = s"$outDir/relations_annotated.csv"

                println(s"[EXPORT] Exporting Nodes to $nodesFile...")
                CsvExporter.exportNodes(session, nodesFile)
                
                println(s"[EXPORT] Exporting Relationships to $relsFile...")
                CsvExporter.exportRels(session, relsFile)

                println("\n[EXPORT] All CSV files successfully created.")
            } finally {
                session.close()
            }



            println("\n[SPARK] Starting Spark session for Parquet conversion...")

            SparkSession.clearActiveSession()
            SparkSession.clearDefaultSession()

            val spark = SparkSession.builder()
            .appName(appName)
            .master(master)
            .config("spark.driver.allowMultipleContexts", "true")
            .getOrCreate()

            spark.sparkContext.setLogLevel("WARN")

            /*val spark = SparkSession.builder()
                .appName(appName)
                .master(master)
                .getOrCreate()

            spark.sparkContext.setLogLevel("WARN")*/

            try {
                val converter = new ConvertCsvToParquet(spark, conf)
                converter.run()
                println("\n[SUCCESS] Pipeline Complete: CSVs converted to Parquet.")
            } catch {
                case e: Exception =>
                    println(s"[ERROR] Spark transformation failed: ${e.getMessage}")
                    e.printStackTrace()
            } finally {
                spark.stop()
                SparkSession.clearActiveSession()
                SparkSession.clearDefaultSession()
            }

        } catch {
            case e: Exception =>
                println(s"[ERROR] Export process failed: ${e.getMessage}")
                e.printStackTrace()
        } finally {
            driver.close()
            println("[INFO] Resources released. Exiting.")
        }
    }
}