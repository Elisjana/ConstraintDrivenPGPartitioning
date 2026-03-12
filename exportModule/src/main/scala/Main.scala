package exportModule

import org.neo4j.driver.{AuthTokens, GraphDatabase, SessionConfig}
import com.typesafe.config.{Config, ConfigFactory}
import org.apache.spark.sql.SparkSession
import java.io.File
import java.nio.file.Paths

object MainExport {

    def main(args: Array[String]): Unit = {

        // 1. Robust Config Loading
        /*val conf: Config = {
            val userDir = System.getProperty("user.dir")
            
            // Try common locations: root/conf or root/exportModule/conf
            val locations = Seq(
                s"$userDir/conf/application.conf",
                s"$userDir/exportModule/conf/application.conf"
            )

            val configFile = locations.map(new File(_)).find(_.exists()) match {
                case Some(f) => f
                case None => 
                    throw new RuntimeException(s"FATAL: application.conf not found. Checked: ${locations.mkString(", ")}")
            }

            println(s"[INFO] Loading config from: ${configFile.getAbsolutePath}")
            ConfigFactory.parseFile(configFile).resolve()
        }*/

        val conf: Config = {
            val baseDir = System.getProperty("user.dir")
            val file    = new File(baseDir + "/conf/application.conf")
            println(s"Loading config from: ${file.getAbsolutePath}, exists=${file.exists()}")
            ConfigFactory.parseFile(file).resolve()
        }

        // 2. Read Config values
        val uri  = conf.getString("neo4j.uri")
        val db   = conf.getString("neo4j.db")
        val user = conf.getString("neo4j.user")
        val pass = conf.getString("neo4j.pass")

        val outDir = if (args.nonEmpty) args(0) else conf.getString("paths.outputDir")
        val appName = conf.getString("sparkParquet.appName")
        val master  = conf.getString("sparkParquet.master")

        // 3. Connect to Neo4j and Export CSVs
        val driver = GraphDatabase.driver(uri, AuthTokens.basic(user, pass))
        
        try {
            val session = driver.session(SessionConfig.forDatabase(db))
            println("[EXPORT] Checking database connection...")
            session.run("RETURN 1").consume()
            println("[EXPORT] Connected OK.\n")

            // Ensure directory exists
            new File(outDir).mkdirs()

            CsvExporter.exportNodes(session, s"$outDir/nodes_annotated.csv")
            CsvExporter.exportRels(session,  s"$outDir/relations_annotated.csv")

            println("\n[EXPORT] ALL CSV files are created.")
            session.close()

            // 4. Initialize Spark and Convert to Parquet
            println("[SPARK] Starting Spark session for Parquet conversion...")
            val spark = SparkSession.builder()
                .appName(appName)
                .master(master)
                .getOrCreate()

            spark.sparkContext.setLogLevel("WARN")
            spark.sparkContext.setLogLevel("OFF")

            try {
                val converter = new ConvertCsvToParquet(spark, conf)
                converter.run()
                println("\n[SUCCESS] All data converted to Parquet.")
            } finally {
                spark.stop()
            }

            session.close()

        } finally {
            driver.close()
            // ADD THESE TWO LINES TO PREVENT THE ERROR:
            System.out.flush() 
            sys.exit(0) 
        }
    }
}