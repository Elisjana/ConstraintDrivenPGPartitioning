package annotationModule

import scala.io.Source
import scala.util.Try
import scala.collection.mutable
import scala.collection.JavaConverters._
import org.neo4j.driver._
import org.neo4j.driver.{AuthTokens, GraphDatabase, SessionConfig, Values}
import com.typesafe.config.{Config, ConfigFactory}
import utils.CommonUtils
import java.io.File


object SemanticGroupAnnotation {

    val conf: Config = {
        val baseDir = System.getProperty("user.dir")
        val file    = new File(baseDir + "/conf/application.conf")
        println(s"Loading config from: ${file.getAbsolutePath}, exists=${file.exists()}")
        ConfigFactory.parseFile(file).resolve()
    }

    val batchSize: Int = conf.getInt("query-tuning.batchsize")
    val maxPreview: Int = conf.getInt("query-tuning.maxRowsPreview")
    val maxbatchsize: Int = conf.getInt("query-tuning.maxbatchsize")
    val constraintBatchSize: Int = conf.getInt("constraint-tuning.constraintBatchSize")
    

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
                        CommonUtils.normalizeRelLabel(asStr(e, "label", "side.edges[].label")),
                        asStr(e, "src", "side.edges[].src"),
                        asStr(e, "dst", "side.edges[].dst")
                    )
                }
                Side(nodes, edges)
            }

            val id      = asStr(js, "id", "id")
            val dataset = js.obj.get("dataset").map(_.str).getOrElse("unknown")
            val ctype   = js.obj.get("type").map(_.str).orElse(js.obj.get("ctype").map(_.str)).getOrElse(throw new IllegalArgumentException("Missing type/ctype"))
            val lhs     = side(requireField(js.obj.get("lhs"), "lhs"))
            val rhs     = side(requireField(js.obj.get("rhs"), "rhs"))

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

        val limit = maxRows.map(n => s" LIMIT $n").getOrElse("")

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
        maxRowsPreview: Option[Int] = Some(maxPreview),
        batchSize: Int = constraintBatchSize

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

    //################################################################### PRINT STATISTICS PER EACH GROUP (Matched or Unmatched) CREATED #######################################################################################
    def printGroupStats(session: Session): Unit = {
        val cypherMatchedGroups =
            """MATCH (n)
              |WHERE exists(n.g_group)
              |RETURN n.g_group AS gid, count(*) AS cnt
              |ORDER BY cnt DESC
              |""".stripMargin

        val cypherUnmatchedGroups =
            """MATCH (n)
              |WHERE NOT exists(n.g_group)
              |RETURN count(n) AS cnt
              |""".stripMargin

        session.readTransaction { tx =>
            val res = tx.run(cypherMatchedGroups)
            while (res.hasNext) {
                val rec = res.next()
                val gid = rec.get("gid").asString()
                val cnt = rec.get("cnt").asLong()
                println(f"  $gid%-20s -> $cnt%10d nodes")
            }
        }

        val unmatched = session.readTransaction { tx =>
            tx.run(cypherUnmatchedGroups).single().get("cnt").asLong()
        }

        println("============== GROUP STATS ==============")
        println(s"  (no g_group yet)   -> $unmatched nodes")
        println("=========================================")
    }


    //################################################################### ASSIGN INDEX TO LABEL GROUP #######################################################################################
    def ensureGroupIndex(session: Session, label: String): Unit = {
        val indexCypher =
            s"""
            |CREATE INDEX g_group_idx_${label.replaceAll("[^A-Za-z0-9_]", "_")}
            |IF NOT EXISTS
            |FOR (n:`$label`)
            |ON (n.g_group)
            |""".stripMargin

        session.writeTransaction { tx =>
            tx.run(indexCypher)
            null
        }

        session.writeTransaction { tx =>
            tx.run("CALL db.awaitIndexes()")
            null
        }

        println(s"[index] ensured index on :$label(g_group)")
    }

    def fetchAllNodeLabels(session: Session): Vector[String] = {
        session.readTransaction { tx =>
            tx.run("CALL db.labels() YIELD label RETURN label")
            .list()
            .asScala
            .map(rec => rec.get("label").asString())
            .toVector
        }
    }

     //################################################################### ASSIGN ALL UNMATCHED NODES TO A GROUP NAMELY (g_OTHER) #######################################################################################
    def assignAllUnmatchedToFallbackGroup(
            session: Session,
            label: String,
            fallbackGroupId: String = "g_OTHER",
            batchSize: Int = maxbatchsize
        ): Long = {

        var totalUpdated = 0L
        var lastBatch    = 0L
        var batchNo      = 0L

        val cypher =
            s"""
            |MATCH (n:`$label`)
            |WHERE n.g_group IS NULL
            |WITH n
            |LIMIT $batchSize
            |SET n.g_group = $$gid
            |RETURN count(n) AS batchCount
            |""".stripMargin

        do {
            batchNo += 1

            lastBatch = session.writeTransaction { tx =>
            tx.run(cypher, Values.parameters("gid", fallbackGroupId))
                .single()
                .get("batchCount")
                .asLong()
            }

            totalUpdated += lastBatch
            //println(s"[$fallbackGroupId][$label] batch #$batchNo updated = $lastBatch")

        } while (lastBatch > 0)

        //println(s"[$fallbackGroupId][$label] TOTAL UPDATED = $totalUpdated")
        totalUpdated
    }


    def assignAllUnmatchedToFallbackGroupAllLabels(
        session: Session,
        fallbackGroupId: String = "g_OTHER",
        batchSize: Int = maxbatchsize
    ): Long = {

        val ignoredLabels = Set("ConstraintMeta", "GroupMeta") // adjust or leave empty
        val labels        = fetchAllNodeLabels(session).filterNot(ignoredLabels.contains)

        println(s"[g_OTHER] Will process labels: ${labels.mkString(", ")}")

        val total = labels.map { lbl => 
            assignAllUnmatchedToFallbackGroup( 
                session = session, 
                label = lbl, 
                fallbackGroupId= fallbackGroupId, 
                batchSize = batchSize ) 

            }.sum

        println(s"[g_OTHER] GRAND TOTAL (all labels) = $total")

        total
    }

}


