package annotationModule

import scala.io.Source
import org.neo4j.driver._
import java.util.Arrays
import scala.collection.JavaConverters._
import scala.util.hashing.MurmurHash3
import org.neo4j.driver.{AuthTokens, GraphDatabase, SessionConfig}
import org.neo4j.driver.Values
import ujson.Value

object SemanticGroupAnnotation {

 //################################################################### CREATE SCALA OBJECTS FROM JSON ################################################################### 
    final case class Node(varName: String, label: String)
    final case class Edge(varName: String, label: String, src: String, dst: String)
    final case class Side(nodes: Vector[Node], edges: Vector[Edge])

    final case class ConstraintObj(
        id: String,
        dataset: String,
        ctype: String,
        lhs: Side,
        rhs: Side
    )

 //################################################################### CHECK IF IS A JSONL OBJECT OR NOT ###################################################################
    private def isWholeJsonObject(s: String): Boolean = {
        val t = s.trim
        if (!t.startsWith("{") || !t.endsWith("}")) return false
        var depth = 0; var i = 0; var inStr = false; var esc = false

        while (i < t.length) {
            val c = t.charAt(i)
            if (inStr) {
                if (!esc && c == '\\') esc = true
                else { if (!esc && c == '"') inStr = false; esc = false }
            } else c match {
                case '"' => inStr = true
                case '{' => depth += 1
                case '}' => depth -= 1
                case _   =>
            }
            i += 1
        }
        depth == 0 && !inStr
    }


    //################################################################### PARSE EACH CONSTRAINT/RULE ###################################################################
    def parseConstraint(line: String): Option[ConstraintObj] = {

        val raw = line.trim
        if (raw.isEmpty || !isWholeJsonObject(raw)) return None

            try {
                val js = ujson.read(raw)

                def requireField[A](opt: Option[A], path: String): A = 
                    opt.getOrElse(throw new IllegalArgumentException("Missing required field: " + path))

                def asStr(o: ujson.Value, key: String, path: String): String = 
                    requireField(o.obj.get(key).map(_.str), path)

                def asArr(o: ujson.Value, key: String): Vector[ujson.Value] = 
                    o.obj.get(key).map(_.arr.toVector).getOrElse(Vector.empty)

                def side(o: ujson.Value): Side = {
                        val nodes = asArr(o, "nodes").map { 
                            n => Node(asStr(n, "var", "side.nodes[].var"), asStr(n, "label", "side.nodes[].label"))
                        }
                        val edges = asArr(o, "edges").map { e =>
                        Edge(
                                asStr(e, "var", "side.edges[].var"),
                                asStr(e, "label", "side.edges[].label"),
                                asStr(e, "src", "side.edges[].src"),
                                asStr(e, "dst", "side.edges[].dst")
                            )
                        }

                        Side(nodes, edges)
                }

            val id      = asStr(js, "id", "id")
            val dataset = js.obj.get("dataset").map(_.str).getOrElse("unknown")

            val ctype   =
                js.obj.get("type").map(_.str)
                .orElse(js.obj.get("ctype").map(_.str))
                .getOrElse(throw new IllegalArgumentException("Missing required field: type/ctype"))

            val lhs = side(requireField(js.obj.get("lhs"), "lhs"))
            val rhs = side(requireField(js.obj.get("rhs"), "rhs"))

            Some(ConstraintObj(id, dataset, ctype, lhs, rhs))


        } catch { case _: Throwable => None }
  }

    //################################################################### READ All CONSTRAINTS/RULES lLINES ###################################################################
    private def readAllLines(path: String): Vector[String] = {
        val src = Source.fromFile(path, "UTF-8")
        try src.getLines().toVector

        finally src.close()
    }

    //################################################################### LOAD CONSTRAINTS/RULES FROM JSONL FILE ###################################################################
    def loadJsonl(path: String, echo: Boolean = false): Vector[ConstraintObj] = {
        val lines = readAllLines(path)
        if (echo) {
            println("=== JSONL LINES READ ===")
            lines.foreach(l => println(s"LINE: $l"))
        }
        lines.flatMap(parseConstraint)
    }

    //################################################################### CYPHER GENERATION QUERIES ###################################################################
    private def buildMatchCypher(side: Side, maxRows: Option[Int] = None): (String, Vector[String]) = {
       
      
        val nodePatterns: Vector[String] = side.nodes.map(n => s"(${n.varName}:${n.label})")
        val edgePatterns: Vector[String] = side.edges.map(e => s"(${e.src})-[:${e.label}]->(${e.dst})")

        val matchParts = (nodePatterns ++ edgePatterns).mkString(", ")
        val nodeVars   = side.nodes.map(_.varName).distinct

        val returnItems = nodeVars.map(v => s"elementId($v) AS ${v}_eid")
        val limit = maxRows.map(n => s" LIMIT $n").getOrElse("")

        val cypher =
            s"""
                |MATCH $matchParts
                |RETURN ${returnItems.mkString(", ")}
                |${limit}
                |""".stripMargin

        (cypher, nodeVars)
    }

  
    //################################################################### FETCH NODE IDs ###################################################################
    def fetchNodeIdRows(session: Session, cypher: String, nodeVars: Vector[String]): Vector[Map[String, String]] = {

        val records = session.executeRead { 
            tx => tx.run(new Query(cypher)).list().asScala.toVector 
        }
        records.map { 
            rec => nodeVars.map(v => s"${v}_eid" -> rec.get(s"${v}_eid").asString()).toMap
        }
    }

    //################################################################### CREATING HASH IDs ###################################################################
    private def hashHex(s: String): String = f"${MurmurHash3.stringHash(s)}%08x"

    //################################################################### RUN CONSTRAINTS ###################################################################
    def runConstraint(
        driverUri: String,
        user: String,
        pass: String,
        dbName: String,
        c: ConstraintObj,
        isDebugMode: Boolean = true,
        maxRowsPreview: Option[Int] = Some(10),   
        batchSize: Int = 50
    ): Unit = {

        val driver = GraphDatabase.driver(driverUri, AuthTokens.basic(user, pass))
        try {
            val session = driver.session(SessionConfig.forDatabase(dbName))
            val result = session.run("RETURN 1 AS ok").single().get("ok").asInt()

            if (result == 1) 
                println("Connected to Neo4j successfully! Authentication OK.")
            else
                println("Connected but unexpected response.")


            val (lhsCypher, nodeLHSVars) = buildMatchCypher(c.lhs, maxRowsPreview.filter(_ => isDebugMode))
            if (isDebugMode) {
                println(s"\n[LHS CYPHER]\n$lhsCypher")
            }

            val lhsRows = fetchNodeIdRows(session, lhsCypher, nodeLHSVars)
            if (lhsRows.isEmpty) {
                println(s"[${c.id}] No LHS matches found. Skipping RHS and writes.")
                session.close(); 
                driver.close(); 

                return

            }else{

                val (rhsCypher, nodeRHSVars) = buildMatchCypher(c.rhs, maxRowsPreview.filter(_ => isDebugMode))
                if (isDebugMode) {
                    println(s"\n[RHS CYPHER]\n$rhsCypher")
                }
                val rhsRows = fetchNodeIdRows(session, rhsCypher, nodeRHSVars)


                //################################################################### GENERATE ANNOTATION GROUP ID ###################################################################
                final case class Assign(eid: String, value: String)

                val propKey = s"g_${c.id}".replaceAll("[^A-Za-z0-9_]", "_")
                val gidBase = s"g:${c.id}"
            
                val lhsAssigns: Vector[Assign] = lhsRows.flatMap { row =>
                    val sig = nodeLHSVars.map(v => row(s"${v}_eid")).mkString("|")
                    val gid = s"$gidBase:LHS:${hashHex(sig)}"

                    nodeLHSVars.map(v => Assign(row(s"${v}_eid"), gid))
                }

                val rhsAssigns: Vector[Assign] = rhsRows.flatMap { row =>
                    val sig = nodeRHSVars.map(v => row(s"${v}_eid")).mkString("|")
                    val gid = s"$gidBase:RHS:${hashHex(sig)}"

                    nodeRHSVars.map(v => Assign(row(s"${v}_eid"), gid))
                }
            

                //################################################################### PRINT UNIQUE GANNOTATION GROUPS FOR QUICK VIEW OF THEM ###################################################################
                val allAssigns: Vector[Assign] = (lhsAssigns ++ rhsAssigns).distinct
                val uniqueGroups = allAssigns.map(_.value).distinct
        
                println(s"[${c.id}] LHS matches: ${lhsRows.size}")
                println(s"[${c.id}] RHS matches: ${rhsRows.size}")
                println(s"[${c.id}] Nodes to annotate (combined): ${allAssigns.size}")
                println(s"[${c.id}] Distinct group ids: ${uniqueGroups.size}")
                println(s"[${c.id}] Group IDs sample: ${uniqueGroups.take(5).mkString(", ")}")

                val topGroups =allAssigns.groupBy(_.value).map { case (k, vs) => k -> vs.size }.toSeq.sortBy { case (_, cnt) => -cnt }.take(5)
                println(s"[${c.id}] Top groups by size:")
                topGroups.foreach { case (gid, n) => println(s"  $gid -> $n nodes") }


                //################################################################### WRITE BACK TO NEO4J USING BATCHES ###################################################################
                if (allAssigns.isEmpty) {
                    println("[write] nothing to annotate.")

                } else {
                    println(s"[write] start: rows=${allAssigns.size}, propKey=$propKey, batchSize=$batchSize")

                    val chunks = allAssigns.grouped(batchSize)
                    var totalUpdated = 0L

                    val writeCypher =
                        s"""
                            |UNWIND $${pairs} AS p
                            |MATCH (n) WHERE elementId(n) = p.eid
                            |SET n.`$propKey` = p.value
                            |RETURN count(n) AS updated
                            |""".stripMargin

                    for (chunk <- chunks) {
                        val javaPairs = chunk.map(a => java.util.Map.of("eid", a.eid, "value", a.value)).asJava
                        val updated = session.executeWrite { tx => tx.run(writeCypher, Values.parameters("pairs", javaPairs)).single().get("updated").asLong()}
                        
                        totalUpdated += updated

                    }

                    println(s"[write] DONE: totalUpdated=$totalUpdated")
                }

                session.close()
                driver.close()
            }


    } catch {
        case auth: org.neo4j.driver.exceptions.AuthenticationException =>
            println("Authentication failed: wrong username or password.")
            auth.printStackTrace()

        case conn: org.neo4j.driver.exceptions.ServiceUnavailableException =>
            println("Cannot connect: Neo4j is not running or wrong URI/port.")
            conn.printStackTrace()
            
        case e: Exception =>
            println("Unknown error:")
            e.printStackTrace()
        }
  }
}