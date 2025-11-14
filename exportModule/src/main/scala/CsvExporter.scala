package exportModule

import java.io.{BufferedWriter, FileWriter}
import scala.collection.JavaConverters._
import org.neo4j.driver._
import org.neo4j.driver.{AuthTokens, GraphDatabase, SessionConfig}


object CsvExporter {

    //################################################################### EXPORT NODES TO CSV ################################################################################################
    def exportNodes(
        session: Session,
        outPath: String
    ): Unit = {

        println(s"[EXPORT] Writing nodes CSV → $outPath")
        val writer = new BufferedWriter(new FileWriter(outPath))

        try {
     
            writer.write("node_ID,label,group_ID\n")
            val q =
                """
                MATCH (n)
                WHERE exists(n.g_group)
                RETURN id(n) AS nodeID,
                    labels(n) AS labels,
                    n.g_group AS annotationGroup
                """

            val result = session.run(q)
            while (result.hasNext) {
                val rec = result.next()

                val id   = rec.get("nodeID").asLong()
                val labs = rec.get("labels").asList((v: AnyRef) => v.toString).asScala.mkString(";")
                val g    = rec.get("annotationGroup").asString("")

                writer.write(s"$id,$labs,$g\n")
            }

        } finally writer.close()

        println("[EXPORT] Nodes CSV finished!")
    }


    //################################################################### EXPORT RELATIONSHIPS TO CSV ################################################################################################
    def exportRels(
        session: Session,
        outPath: String
    ): Unit = {

        println(s"[export] Writing relationships CSV → $outPath")
        val writer = new BufferedWriter(new FileWriter(outPath))

        try {
            writer.write("rel_ID,src_ID,dst_ID,rel_Type\n")
            val q =
                """
                MATCH (a)-[r]->(b)
                WHERE exists(a.g_group) OR exists(b.g_group)
                RETURN id(r) AS rid, id(a) AS src, id(b) AS dst, type(r) AS typ
                """

            val result = session.run(q)
            while (result.hasNext) {
                val rec  = result.next()
                val rid  = rec.get("rid").asLong()
                val src  = rec.get("src").asLong()
                val dst  = rec.get("dst").asLong()
                val typ  = rec.get("typ").asString()

                writer.write(s"$rid,$src,$dst,$typ\n")
            }

        } finally writer.close()

        println("[export] Relationships CSV finished.")
    }


    //################################################################### EXPORT BOTH (NODES + RELATIONSHIPS) ################################################################################################
    def runExport(
        uri: String,
        user: String,
        pass: String,
        dbName: String,
        outDir: String
    ): Unit = {

        val driver = GraphDatabase.driver(uri, AuthTokens.basic(user, pass))
        try {
            val session = driver.session(SessionConfig.forDatabase(dbName))

            println("[EXPORT] Checking database connection...")
            session.run("RETURN 1").consume()
            println("[EXPORT] Connected OK.\n")

            exportNodes(session, s"$outDir/nodes_annotated.csv")
            exportRels(session,  s"$outDir/relations_annotated.csv")

            println("\n[EXPORT] ALL CSV files are created.")

            session.close()

        } finally driver.close()
    }

}