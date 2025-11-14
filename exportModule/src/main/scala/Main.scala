package exportModule

import org.neo4j.driver.{AuthTokens, GraphDatabase, SessionConfig}
import java.nio.file.{Files, Paths}

object Main {

    def main(args: Array[String]): Unit = {


        //################################################################### HELPER AND NEO4J CONFIGURATIONS ################################################################################################
        val outDir = "/mnt/c/Projects/PhD/ConstraintDrivenPGPartitioning/output/neo4jExport"

        val uri  = sys.env.getOrElse("NEO4J_URI",  "bolt://localhost:7687")
        val db   = sys.env.getOrElse("NEO4J_DB",   "neo4j")
        val user = sys.env.getOrElse("NEO4J_USER", "neo4j")
        val pass = sys.env.getOrElse("NEO4J_PASS", "password")

        Files.createDirectories(Paths.get(outDir))
        println(s"CSV Exporter started. Output: $outDir | DB: $db")


        //################################################################### EXPORT ALL ANNOTATED NODES AND RELATIONSHIPS ################################################################################################
        CsvExporter.runExport(
            uri    = uri,
            user   = user,
            pass   = pass,
            dbName = db,
            outDir = outDir
        )

        println(s"EXPORT completed. Files saved under: $outDir")

    }
}