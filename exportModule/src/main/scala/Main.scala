package exportModule

import org.neo4j.driver.{AuthTokens, GraphDatabase, SessionConfig}
import com.typesafe.config.{Config, ConfigFactory}
import java.io.File


object Main {

    def main(args: Array[String]): Unit = {

        //################################################################### HELPER AND NEO4J CONFIGURATIONS ################################################################################################
        val conf: Config = {
            val baseDir = System.getProperty("user.dir")
            val file    = new File(baseDir + "/conf/application.conf")
            println(s"Loading config from: ${file.getAbsolutePath}, exists=${file.exists()}")
            ConfigFactory.parseFile(file).resolve()
        }

        // Read output directory & Neo4j details
        val outDir = conf.getString("paths.outputDir")
        val uri    = conf.getString("neo4j.uri")
        val db     = conf.getString("neo4j.db")
        val user   = conf.getString("neo4j.user")
        val pass   = conf.getString("neo4j.pass")


        //################################################################### EXPORT ALL ANNOTATED NODES AND RELATIONSHIPS ################################################################################################
        CsvExporter.runExport(
            uri    = uri,
            user   = user,
            pass   = pass,
            dbName = db,
            outDir = outDir
        )

        //################################################################### PRINT STATUS ################################################################################################
        println(s"=====================================")
        println(s" CSV Exporter Started")
        println(s" Output Directory : $outDir")
        println(s" Neo4j DB         : $db")
        println(s"=====================================")
        println(s"EXPORT completed. Files saved under: $outDir")

    }
}