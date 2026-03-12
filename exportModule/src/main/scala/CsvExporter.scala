package exportModule

import java.io.{BufferedWriter, FileWriter, File} 
import scala.collection.JavaConverters._
import org.neo4j.driver.Session

object CsvExporter {


    private def ensureDirectoryExists(filePath: String): Unit = {
        val file = new File(filePath)
        val parent = file.getParentFile
        if (parent != null && !parent.exists()) {
        println(s"[io] Creating missing directory: ${parent.getAbsolutePath}")
        parent.mkdirs() // This creates the entire folder tree (mkdir -p)
        }
    }

    //################################################################### EXPORT NODES TO CSV ################################################################################################
    def exportNodes(
            session: Session,
            outPath: String
        ): Unit = {


        ensureDirectoryExists(outPath)

        println(s"[EXPORT] Writing nodes CSV → $outPath")
        val writer = new BufferedWriter(new FileWriter(outPath))

        try {
            writer.write("node_ID,labels,g_group,g_group_merged,g_group_merged_key,properties_json\n")

            val q =
            """
            MATCH (n)
            WHERE exists(n.g_group_merged)
            RETURN
                toString(n.id)          AS nodeID,
                labels(n)               AS labels,
                n.g_group               AS rawGroup,
                n.g_group_merged        AS mergedGroup,
                n.g_group_merged_key    AS mergedKey,
                properties(n)           AS props
            """

            val result = session.run(q)

            while (result.hasNext) {

                val rec     = result.next()
                val nodeID  = rec.get("nodeID").asString()
                val labs    = rec.get("labels").asList((v: AnyRef) => v.toString).asScala.mkString(";")

                val rawG =
                    if (rec.get("rawGroup").isNull) ""
                    else rec.get("rawGroup").asString("")

                val mergedG =
                    if (rec.get("mergedGroup").isNull) ""
                    else rec.get("mergedGroup").asString("")

                val mergedKey =
                    if (rec.get("mergedKey").isNull) ""
                    else rec.get("mergedKey").asString("")

                val propsMap = rec.get("props").asMap().asScala


                val filteredProps = propsMap.filter { case (k, _) =>
                        !k.startsWith("g_") && !k.startsWith("GGD_")}

                val propsJson =filteredProps
                    .map { case (k, v) =>
                        val escaped = v.toString.replace("\"", "\\\"")
                        "\"" + k + "\":\"" + escaped + "\""
                    }.mkString("{", ",", "}")

                writer.write(s"$nodeID,$labs,$rawG,$mergedG,$mergedKey,$propsJson\n")
                        }

            } finally {
                writer.close()
        }

            println("[EXPORT] Nodes CSV finished!")
    }

    //################################################################### EXPORT RELATIONSHIPS TO CSV ################################################################################################
    def exportRels(
            session: Session,
            outPath: String
        ): Unit = {

        ensureDirectoryExists(outPath)

        println(s"[EXPORT] Writing relationships CSV → $outPath")
        val writer = new BufferedWriter(new FileWriter(outPath))

        try {
            writer.write("rel_ID,src_ID,dst_ID,rel_Type,rel_properties_json\n")

            val q =
            """
            MATCH (a)-[r]->(b)
            WHERE exists(a.g_group_merged) OR exists(b.g_group_merged)
            RETURN
                toString(
                CASE
                    WHEN exists(r.id) THEN r.id
                    ELSE id(r)
                END
                )              AS relID,
                toString(a.id) AS srcID,
                toString(b.id) AS dstID,
                type(r)        AS typ,
                properties(r)  AS props
            """

            val result = session.run(q)
            while (result.hasNext) {
                val rec = result.next()
                val rid = rec.get("relID").asString()
                val src = rec.get("srcID").asString()
                val dst = rec.get("dstID").asString()
                val typ = rec.get("typ").asString()

                val propsMap = rec.get("props").asMap().asScala

                val filteredProps = propsMap.filter { case (k, _) =>
                    !k.startsWith("g_") && !k.startsWith("GGD_")}

                val propsJson =
                    filteredProps
                    .map { case (k, v) =>
                        val escaped = v.toString.replace("\"", "\\\"")
                        "\"" + k + "\":\"" + escaped + "\""
                    }
                    .mkString("{", ",", "}")

                writer.write(s"$rid,$src,$dst,$typ,$propsJson\n")
            }

        } finally {
            writer.close()
        }

        println("[EXPORT] Relationships CSV finished.")
    }
}