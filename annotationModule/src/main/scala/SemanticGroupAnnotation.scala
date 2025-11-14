package annotationModule

import scala.io.Source
import scala.util.Try
import scala.collection.mutable
import scala.collection.JavaConverters._
import org.neo4j.driver._
import org.neo4j.driver.{AuthTokens, GraphDatabase, SessionConfig, Values}


// ====================================================================================================================================================================================
// End-to-end implementation that:
// - Reads constraints from a JSON/JSONL file 
// - For each constraint: matches LHS; if there are LHS matches, it also matches RHS
// - Computes a canonical LHS signature (labels + rels + topology)
// - Reuses a single group id per LHS signature across constraints/runs
// - Annotates ALL matched LHS+RHS nodes with appropriate ids
// ====================================================================================================================================================================================


object SemanticGroupAnnotation {

    //################################################################### DATA MODEL PARSED FROM JSON #######################################################################################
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

    //################################################################### UTILITIES ################################################################################################################
    private def hashHex(s: String): String = f"${scala.util.hashing.MurmurHash3.stringHash(s)}%08x"


    //###################################################################  NORMALIZE RELATIONSHIPS FROM JSON FILE ##################################################################################
    private def normalizeRelLabel(label: String): String = {

        val low = label.trim.toLowerCase

        if (low.startsWith("hasmoderator"))      "HAS_MODERATOR"
        else if (low.startsWith("hasmember"))    "HAS_MEMBER"
        else if (low.startsWith("hascreator"))   "HAS_CREATOR"
        else if (low.startsWith("replyof"))      "REPLY_OF"
        else if (low.startsWith("knows"))        "KNOWS"
        else if (low.startsWith("hasinterest"))  "HAS_INTEREST"
        else if (low.startsWith("likes"))        "LIKES"
        else if (low.startsWith("studyat"))      "STUDY_AT"
        else if (low.startsWith("containerof"))  "CONTAINER_OF"
        else if (low.startsWith("workat"))       "WORK_AT"
        else if (low.startsWith("hastag"))       "HAS_TAG"
        else if (low.startsWith("islocatedin"))  "IS_LOCATED_IN"
        else if (low.startsWith("ispartof"))     "IS_PART_OF"
        else if (low.startsWith("hastype"))      "HAS_TYPE"
        else if (low.startsWith("issubclassof")) "IS_SUBCLASS_OF"

        else label.trim
    }

    //###################################################################  CHECK IF WELL-FORMED JSON #######################################################################################
    private def isWholeJsonObject(s: String): Boolean = {
        val t = s.trim
        if (!t.startsWith("{") || !t.endsWith("}")) return false

        var depth = 0
        var i     = 0
        var inStr = false
        var esc   = false

        while (i < t.length) {
            val c = t.charAt(i)
            if (inStr) {
                if (!esc && c == '\\') 
                    esc = true
                else {
                    if (!esc && c == '"') inStr = false
                    esc = false
                }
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

    //################################################################### EXTRACTS PRETTY-PRINTED JSON OBJECT #######################################################################################
    private def splitJsonObjects(text: String): Vector[String] = {
        val out   = mutable.ArrayBuffer[String]()
        var depth = 0
        var start = -1
        var i     = 0
        var inStr = false
        var esc   = false

        while (i < text.length) {
            val c = text.charAt(i)
            if (inStr) {
                if (esc) esc = false
                else if (c == '\\') esc = true
                else if (c == '"') inStr = false

            } else {
                if (c == '"') inStr = true
                else if (c == '{') { 
                    if (depth == 0) start = i; depth += 1 
                }

                else if (c == '}') {
                    depth -= 1
                    if (depth == 0 && start >= 0) {
                        out += text.substring(start, i + 1)
                        start = -1
                    }
                }
            }
            i += 1
        }

        out.toVector
    }

    //################################################################### LOAD CONSTRAINTS FROM JSON FILE #######################################################################################
    def loadConstraints(path: String, echo: Boolean = false): Vector[ConstraintObj] = {
        val src = Source.fromFile(path, "UTF-8")
        try {
            val text   = src.mkString
            val chunks: Vector[String] =
                if (text.trim.startsWith("{"))
                    splitJsonObjects(text)
                else
                    text.split("\n").toVector.map(_.trim).filter(_.nonEmpty)

            if (echo) println(s"[reader] objects=${chunks.size}")
                chunks.flatMap(parseConstraint)

        } finally src.close()
    }

    //################################################################### PARSE A SINGLE CONSTRAINT INTO CONSTRAINTOBJ #######################################################################################
    def parseConstraint(line: String): Option[ConstraintObj] = {

        val raw = line.trim
        if (raw.isEmpty || !isWholeJsonObject(raw)) 
            return None

        try {
            val js = ujson.read(raw)

            def requireField[A](opt: Option[A], path: String): A = opt.getOrElse(throw new IllegalArgumentException("Missing required field: " + path))
            def asStr(o: ujson.Value, key: String, path: String): String = requireField(o.obj.get(key).map(_.str), path)
            def asArr(o: ujson.Value, key: String): Vector[ujson.Value] =  o.obj.get(key).map(_.arr.toVector).getOrElse(Vector.empty)

            def side(o: ujson.Value): Side = {
                val nodes = asArr(o, "nodes").map { n =>
                    Node(asStr(n, "var", "side.nodes[].var"), asStr(n, "label", "side.nodes[].label"))
                }
                val edges = asArr(o, "edges").map { e =>
                    Edge(
                        asStr(e, "var", "side.edges[].var"),
                        normalizeRelLabel(asStr(e, "label", "side.edges[].label")),
                        asStr(e, "src", "side.edges[].src"),
                        asStr(e, "dst", "side.edges[].dst")
                    )
                }
                Side(nodes, edges)
            }

            val id      = asStr(js, "id", "id")
            val dataset = js.obj.get("dataset").map(_.str).getOrElse("unknown")
            val ctype = js.obj.get("type").map(_.str).orElse(js.obj.get("ctype").map(_.str)).getOrElse(throw new IllegalArgumentException("Missing type/ctype"))
            val lhs = side(requireField(js.obj.get("lhs"), "lhs"))
            val rhs = side(requireField(js.obj.get("rhs"), "rhs"))

            Some(ConstraintObj(id, dataset, ctype, lhs, rhs))

        } catch { case _: Throwable => None }
    }

    //################################################################### CREATE ONE SHARED GROUP PER LHS PATTERNS #######################################################################################
    private val groupCache = mutable.Map.empty[String, String]

    private def lhsSignature(side: Side): String = {
        val varToLabel = side.nodes.map(n => n.varName -> n.label).toMap
        val nodePart   = side.nodes.map(_.label).sorted.mkString(",")

        val edgePart = side.edges.map { e =>
            val srcL = varToLabel.getOrElse(e.src, e.src)
            val rel  = e.label.toUpperCase
            val dstL = varToLabel.getOrElse(e.dst, e.dst)

            s"$srcL-$rel->$dstL"

        }.sorted.mkString("|")

        s"nodes[$nodePart]|edges[$edgePart]"
    }

    //################################################################### EXAMINE WHICH GROUP SHOULD BE USED FOR EACH LHS PATTERN #######################################################################################
    private def resolveGroupId(session: Session, signature: String): String = {
        groupCache.getOrElseUpdate(signature, {
            val q =
                """
                |MATCH (n)
                |WHERE n.g_group_pattern = $pattern
                |RETURN n.g_group AS gid
                |LIMIT 1
                |""".stripMargin

            val maybe = session.readTransaction { tx =>
                val recs = tx.run(q, Values.parameters("pattern", signature)).list()
                if (recs.isEmpty) null
                else recs.get(0).get("gid").asString(null)
            }

            if (maybe != null) maybe
            else s"g:${hashHex(signature)}"
        })
    }

  
    //################################################################### CREATE CYPHER QUERIES FOR LHS (MANDATORY) + RHS (OPTIONAL) #######################################################################################
    private def buildMatchCypher(side: Side, maxRows: Option[Int] = None): (String, Vector[String]) = {
        
        val nodePatterns: Vector[String] = side.nodes.map(n => s"(${n.varName}:${n.label})")
        val edgePatterns: Vector[String] = side.edges.map(e => s"(${e.src})-[:${e.label}]->(${e.dst})")
        val matchParts = (nodePatterns ++ edgePatterns).mkString(", ")
        val nodeVars   = side.nodes.map(_.varName).distinct
        val returnItems = nodeVars.map(v => s"id($v) AS ${v}_id")

        val limit       = maxRows.map(n => s" LIMIT $n").getOrElse("")

        val cypher =
            s"""
            |MATCH %s
            |RETURN %s%s
            |""".stripMargin.format(matchParts, returnItems.mkString(", "), limit)

        (cypher, nodeVars)
    }

    //################################################################### FETCH A LIST OF ALL EXACT MATCHES COMBINATIONS #######################################################################################
    def fetchNodeIdRows(session: Session, cypher: String, nodeVars: Vector[String]): Vector[Map[String, String]] = {
        
        val records: Vector[org.neo4j.driver.Record] = session.readTransaction { tx =>
            tx.run(cypher).list().asScala.toVector
        }
        records.map { rec =>
            nodeVars.iterator
            .map { v => s"${v}_id" -> java.lang.Long.toString(rec.get(s"${v}_id").asLong()) }
            .toMap
        }
    }

    //################################################################### MAIN OPERATIONS PER CONSTRAINTS #######################################################################################
    def runConstraint(
        session: Session,
        c: ConstraintObj,
        isDebugMode: Boolean = true,
        maxRowsPreview: Option[Int] = Some(10),
        batchSize: Int = 2000

    ): Unit = {

        val (lhsCypher, nodeLHSVars) = buildMatchCypher(c.lhs, maxRowsPreview.filter(_ => isDebugMode))
        if (isDebugMode)
            println(s"\n[LHS CYPHER]\n$lhsCypher")

        val lhsRows = fetchNodeIdRows(session, lhsCypher, nodeLHSVars)
        if (lhsRows.isEmpty) {
            println(s"[${c.id}] No LHS matches found. Skipping RHS and writes.")
            return
        }

        val (rhsCypher, nodeRHSVars) = buildMatchCypher(c.rhs, maxRowsPreview.filter(_ => isDebugMode))
        if (isDebugMode)
            println(s"\n[RHS CYPHER]\n$rhsCypher")

        val rhsRows = fetchNodeIdRows(session, rhsCypher, nodeRHSVars)


        final case class Assign(eid: String, gid: String)
        val propKeyPerConstraint = s"${c.id}".replaceAll("[^A-Za-z0-9_]", "_")
        val signature            = lhsSignature(c.lhs)
        val groupId              = resolveGroupId(session, signature)

        val lhsAssigns: Vector[Assign] = lhsRows.flatMap(row => nodeLHSVars.map(v => Assign(row(s"${v}_id"), groupId)))
        val rhsAssigns: Vector[Assign] = rhsRows.flatMap(row => nodeRHSVars.map(v => Assign(row(s"${v}_id"), groupId)))
        val allAssigns: Vector[Assign] = (lhsAssigns ++ rhsAssigns).distinct

        val uniqueNodes = allAssigns.map(_.eid).distinct.size
        println(s"[${c.id}] LHS matches: ${lhsRows.size}")
        println(s"[${c.id}] RHS matches: ${rhsRows.size}")
        println(s"[${c.id}] Nodes to annotate (combined): ${allAssigns.size} (unique: $uniqueNodes)")
        println(s"[${c.id}] GroupId: $groupId | Sig: $signature")

        if (allAssigns.isEmpty) {
            println("[write] nothing to annotate.")
            return
        }

        val writeCypher =
            s"""
                |UNWIND $$pairs AS p
                |MATCH (n)
                |WHERE id(n) = toInteger(p.eid)
                |SET n.`g_group`     = p.gid,
                |    n.`g_group_sig` = $$sig,
                |    n.`%s`          = p.gid
                |RETURN count(n) AS updated
                |""".stripMargin.format(propKeyPerConstraint)

        var totalUpdated = 0L

        for (chunk <- allAssigns.grouped(batchSize)) {
            val javaPairs = chunk.map(a => java.util.Map.of("eid", a.eid, "gid", a.gid)).asJava

            val updated = session.writeTransaction { tx => tx
                .run(writeCypher, Values.parameters("pairs", javaPairs, "sig", signature))
                .single().get("updated").asLong()
            }
            totalUpdated += updated
        }

        println(s"[write] DONE: totalUpdated=$totalUpdated")
    }
}
