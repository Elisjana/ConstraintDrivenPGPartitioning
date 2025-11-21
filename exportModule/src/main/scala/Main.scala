package exportModule

import org.neo4j.driver.{AuthTokens, GraphDatabase, SessionConfig}
import com.typesafe.config.{Config, ConfigFactory}
import java.io.File

object MainExport {

    def main(args: Array[String]): Unit = {

        val conf: Config = {
            val baseDir = System.getProperty("user.dir")
            val file    = new File(baseDir + "/conf/application.conf")
            println(s"Loading config from: ${file.getAbsolutePath}, exists=${file.exists()}")
            ConfigFactory.parseFile(file).resolve()
        }

        //################################################################### READ INPUT ################################################################################################
        val uri  = conf.getString("neo4j.uri")
        val db   = conf.getString("neo4j.db")
        val user = conf.getString("neo4j.user")
        val pass = conf.getString("neo4j.pass")

        val outDir =
            if (args.nonEmpty) args(0)
            else conf.getString("paths.outputDir")


        //################################################################### CONNECT ONCE TO NEO4J AND RUN ANNOTATIONS #######################################################################################
        val driver = GraphDatabase.driver(uri, AuthTokens.basic(user, pass))
        
        try {
            val session = driver.session(SessionConfig.forDatabase(db))

            println("[EXPORT] Checking database connection...")
            session.run("RETURN 1").consume()
            println("[EXPORT] Connected OK.\n")

            CsvExporter.exportNodes(session, s"$outDir/nodes_annotated.csv")
            CsvExporter.exportRels(session,  s"$outDir/relations_annotated.csv")

            println("\n[EXPORT] ALL CSV files are created.")

            session.close()

            } finally {

                driver.close()

            }
        }
}