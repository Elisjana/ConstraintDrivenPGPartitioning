package annotationModule

import scala.io.Source
import scala.util.{Try, Success, Failure}
import scala.collection.mutable
import scala.collection.JavaConverters._
import org.neo4j.driver._
import com.typesafe.config.{Config, ConfigFactory}
import utils.CommonUtils
import java.io.File

object SemanticAnnotation {

    // --- CONFIG & MODELS ---
    val conf: Config = {
        val baseDir = System.getProperty("user.dir")
        val file    = new File(baseDir + "/conf/application.conf")
        ConfigFactory.parseFile(file).resolve()
    }
    val batchSize: Int = conf.getInt("query-tuning.batchsize")

    final case class Node(varName: String, label: String)
    final case class Edge(varName: String, label: String, src: String, dst: String)
    final case class Side(nodes: Vector[Node], edges: Vector[Edge])
    final case class ConstraintObj(id: String, dataset: String, ctype: String, lhs: Side, rhs: Side)

    // --- LOGIC METHODS ---

    private def lhsSignature(side: Side): String = {
        val varToLabel = side.nodes.map(n => n.varName -> n.label).toMap
        val nodePart = side.nodes.map(_.label).distinct.sorted.mkString(",")
        val edgePart = side.edges.map { e =>
            val srcL = varToLabel.getOrElse(e.src, e.src)
            val rel  = e.label.toUpperCase
            val dstL = varToLabel.getOrElse(e.dst, e.dst)
            s"$srcL-$rel->$dstL"
        }.distinct.sorted.mkString("|")
        if (nodePart.isEmpty && edgePart.isEmpty) "" else s"nodes[$nodePart]|edges[$edgePart]"
    }

    private def propKeyForConstraint(c: ConstraintObj): String = c.id.replaceAll("[^A-Za-z0-9_]", "_")
    private def hashHex(s: String): String = f"${scala.util.hashing.MurmurHash3.stringHash(s)}%08x"




    // This version accepts the 4 arguments your Main.scala is sending
    def runConstraint(session: Session, c: ConstraintObj, isDebugMode: Boolean, bSize: Int): Unit = {
        // We just ignore the 'isDebugMode' boolean and call the real logic
        runConstraint(session, c, bSize)
    }

    // This is the actual logic method
    def runConstraint(session: Session, c: ConstraintObj, bSize: Int): Unit = {
        val sig = lhsSignature(c.lhs)
        if (sig.isEmpty || sig == "nodes[]|edges[]") return 

        val propKey = propKeyForConstraint(c)
        val gid = s"g:${hashHex(sig)}" 
        
        val lhsPattern = buildPattern(c.lhs)
        val rhsPattern = buildPattern(c.rhs)
        val allVars = (c.lhs.nodes.map(_.varName) ++ c.rhs.nodes.map(_.varName)).distinct
        val listConcat = allVars.mkString("[", ",", "]")

        val fetchQuery = s"MATCH $lhsPattern OPTIONAL MATCH $rhsPattern WITH $listConcat AS nodes UNWIND nodes AS n RETURN DISTINCT id(n) AS nid"

        val allIds = session.readTransaction(new TransactionWork[Vector[Long]] {
            override def execute(tx: Transaction): Vector[Long] = {
                tx.run(fetchQuery).list().asScala.flatMap(r => if (r.get("nid").isNull) None else Some(r.get("nid").asLong())).toVector
            }
        })

        if (allIds.nonEmpty) {
            allIds.grouped(bSize).foreach { batch =>
                session.writeTransaction(new TransactionWork[Unit] {
                    override def execute(tx: Transaction): Unit = {
                        tx.run(s"UNWIND $$ids AS nid MATCH (n) WHERE id(n) = nid SET n.`$propKey` = $$sig, n.g_group = $$gid, n.g_group_sig = $$sig", 
                            Values.parameters("ids", batch.asJava, "sig", sig, "gid", gid))
                    }
                })
            }
        }
    }

    /**
     * PHASE 2: Merging logic updated for CONTEXTUAL ISOLATION
     * Now requires EXACT label set matches instead of subsets.
     */
    def computeMergedGroupsAllLabels(session: Session, constraints: Vector[ConstraintObj]): Long = {
        val allSigs = constraints.map(c => lhsSignature(c.lhs))
            .filter(s => s.nonEmpty && s != "nodes[]|edges[]").distinct
        
        val dominanceMap = mutable.Map[String, String]()
        val sortedByComplexity = allSigs.sortBy(_.length).reverse

        // 2. Build Hierarchy based on EXACT MATCHES (Option B)
        for (i <- sortedByComplexity.indices) {
            val parentSig = sortedByComplexity(i)
            val parentNodes = parentSig.split('|')(0).replaceAll("nodes\\[|\\]", "").split(",").toSet

            for (j <- (i + 1) until sortedByComplexity.length) {
                val childSig = sortedByComplexity(j)
                val childNodes = childSig.split('|')(0).replaceAll("nodes\\[|\\]", "").split(",").toSet
                
                // CHANGE: Use exact equality (==) for contextual isolation
                if (childNodes.nonEmpty && childNodes == parentNodes) {
                    dominanceMap(childSig) = dominanceMap.getOrElse(parentSig, parentSig)
                }
            }
        }

        // 3. Perform the Merge in the Database
        var totalUpdated = 0L
        val uniqueInitialGids = allSigs.map(s => s"g:${hashHex(s)}").toSet

        uniqueInitialGids.foreach { initialGid =>
            val sigQuery = "MATCH (n) WHERE n.g_group = $gid RETURN DISTINCT n.g_group_sig AS sig LIMIT 1"
            val rawSigOpt = session.readTransaction(new TransactionWork[Option[String]] {
                override def execute(tx: Transaction): Option[String] = {
                    val res = tx.run(sigQuery, Values.parameters("gid", initialGid))
                    if (res.hasNext) Some(res.next().get("sig").asString()) else None
                }
            })

            rawSigOpt.foreach { rawSig =>
                val finalSig = dominanceMap.getOrElse(rawSig, rawSig)
                val mergedGid = "gM:" + hashHex(finalSig)

                var lastId = -1L
                var hasMore = true
                while (hasMore) {
                    val batchQuery = "MATCH (n) WHERE id(n) > $lastId AND n.g_group = $gid RETURN id(n) AS nid ORDER BY id(n) LIMIT $bSize"
                    val currentLastId = lastId
                    val ids = session.readTransaction(new TransactionWork[Vector[Long]] {
                        override def execute(tx: Transaction): Vector[Long] = {
                            tx.run(batchQuery, Values.parameters(
                                "lastId", java.lang.Long.valueOf(currentLastId), 
                                "gid", initialGid, 
                                "bSize", java.lang.Integer.valueOf(batchSize)
                            )).list().asScala.map(_.get("nid").asLong()).toVector
                        }
                    })

                    if (ids.isEmpty) hasMore = false 
                    else {
                        session.writeTransaction(new TransactionWork[Unit] {
                            override def execute(tx: Transaction): Unit = {
                                tx.run("UNWIND $ids AS nid MATCH (n) WHERE id(n) = nid SET n.g_group_merged = $mgid, n.g_group_merged_key = $mkey",
                                    Values.parameters("ids", ids.asJava, "mgid", mergedGid, "mkey", finalSig))
                            }
                        })
                        totalUpdated += ids.size
                        lastId = ids.last
                    }
                }
            }
        }
        totalUpdated
    }

    // --- SUMMARY PRINTER ---
    def printFinalMergedSummary(session: Session): Unit = {
        val query = 
            """MATCH (n) 
               |WHERE n.g_group_merged IS NOT NULL 
               |RETURN n.g_group_merged AS gid, 
               |       n.g_group_merged_key AS gkey, 
               |       labels(n)[0] AS lbl, 
               |       count(*) AS cnt 
               |ORDER BY gid, cnt DESC""".stripMargin

        session.readTransaction(new TransactionWork[Unit] {
            override def execute(tx: Transaction): Unit = {
                val res = tx.run(query)
                // Map: GID -> (Signature, TotalNodes, Map(Label -> Count))
                val summary = mutable.Map[String, (String, Long, mutable.Map[String, Long])]()

                while (res.hasNext) {
                    val rec = res.next()
                    val gid = rec.get("gid").asString()
                    val key = rec.get("gkey").asString()
                    val lbl = rec.get("lbl").asString()
                    val cnt = rec.get("cnt").asLong()

                    val (existingKey, total, labelCounts) = summary.getOrElse(gid, (key, 0L, mutable.Map[String, Long]()))
                    labelCounts(lbl) = labelCounts.getOrElse(lbl, 0L) + cnt
                    summary(gid) = (existingKey, total + cnt, labelCounts)
                }

                println("\n" + "=" * 100)
                println("FINAL SEMANTIC PARTITION SUMMARY (EXACT CONTEXTUAL MATCHING)")
                println("=" * 100)
                
                summary.toSeq.sortBy(_._2._2).reverse.foreach { case (gid, (key, total, labels)) =>
                    println(f"\nGROUP ID      : $gid")
                    println(f"TOTAL NODES   : $total")
                    
                    // Logic to show all unique labels involved in this group
                    val uniqueLabels = labels.keys.toSeq.sorted.mkString(", ")
                    println(f"UNIQUE LABELS : [ $uniqueLabels ]")

                    val parts = key.split('|')
                    val nodesPart = if (parts.length > 0) parts(0) else "N/A"
                    val edgesPart = if (parts.length > 1) parts(1) else "N/A"
                    
                    println(f"LHS ANCHOR    :")
                    println(f"  - Nodes Involved: $nodesPart")
                    println(f"  - Edges Involved: $edgesPart")
                    
                    println("NODE DISTRIBUTION (RHS CARGO):")
                    labels.toSeq.sortBy(_._2).reverse.foreach { case (lbl, count) =>
                        println(f"  - $lbl%-15s : $count")
                    }
                    println("-" * 60)
                }
            }
        })
    }

    def printMergedGroupStatsAllLabels(session: Session, limit: Int): Unit = printFinalMergedSummary(session)

    // --- UTILITIES ---
    def fetchAllNodeLabels(session: Session): Vector[String] = session.readTransaction(new TransactionWork[Vector[String]] { override def execute(tx: Transaction): Vector[String] = tx.run("CALL db.labels() YIELD label RETURN label").list().asScala.map(_.get("label").asString()).toVector })
    
    
    def ensureGroupIndex(session: Session, label: String): Unit = session.writeTransaction(new TransactionWork[Unit] { override def execute(tx: Transaction): Unit = tx.run(s"CREATE INDEX IF NOT EXISTS FOR (n:`$label`) ON (n.g_group)") })
    
    
    //def assignAllUnmatchedToFallbackGroupAllLabels(session: Session, gid: String, bSize: Int): Unit = { fetchAllNodeLabels(session).foreach { lbl => var hasMore = true; while(hasMore) { val res = session.writeTransaction(new TransactionWork[Long] { override def execute(tx: Transaction): Long = tx.run(s"MATCH (n:`$lbl`) WHERE n.g_group IS NULL WITH n LIMIT $bSize SET n.g_group = $$gid RETURN count(n) as cnt", Values.parameters("gid", gid)).single().get("cnt").asLong() }); if (res < bSize) hasMore = false } } }
    
    def assignAllUnmatchedToFallbackGroupAllLabels(session: Session, gid: String, bSize: Int): Unit = {
        val fallbackSig = "nodes[UNMATCHED]|edges[NONE]"
        val mergedGid = "gM:OTHER"
        
        fetchAllNodeLabels(session).foreach { lbl => 
            var hasMore = true
            while(hasMore) { 
                val res = session.writeTransaction(new TransactionWork[Long] { 
                    override def execute(tx: Transaction): Long = tx.run(
                        s"""MATCH (n:`$lbl`) 
                        |WHERE n.g_group IS NULL 
                        |WITH n LIMIT $bSize 
                        |SET n.g_group = $$gid, 
                        |    n.g_group_sig = $$sig, 
                        |    n.g_group_merged = $$mgid, 
                        |    n.g_group_merged_key = $$sig
                        |RETURN count(n) as cnt""".stripMargin, 
                        Values.parameters("gid", gid, "sig", fallbackSig, "mgid", mergedGid)
                    ).single().get("cnt").asLong() 
                })
                if (res < bSize) hasMore = false 
            } 
        } 
    }
    
    def loadConstraints(path: String, echo: Boolean): Vector[ConstraintObj] = { val src = Source.fromFile(path, "UTF-8"); try { val text = src.mkString; val chunks = if (text.trim.startsWith("{")) splitJsonObjects(text) else text.split("\n").toVector; val parsed = chunks.flatMap(parseConstraint); if (echo) println(s"[load] parsed ${parsed.size} constraints from $path"); parsed } finally src.close() }
    private def splitJsonObjects(text: String): Vector[String] = { val out = mutable.ArrayBuffer[String](); var d = 0; var s = -1; var i = 0; var str = false; var esc = false; while (i < text.length) { val c = text.charAt(i); if (str) { if (esc) esc = false else if (c == '\\') esc = true else if (c == '"') str = false } else { if (c == '"') str = true else if (c == '{') { if (d == 0) s = i; d += 1 } else if (c == '}') { d -= 1; if (d == 0 && s >= 0) { out += text.substring(s, i + 1); s = -1 } } }; i += 1 }; out.toVector }
    private def parseConstraint(l: String): Option[ConstraintObj] = Try { val js = ujson.read(l.trim); def side(o: ujson.Value) = Side(o.obj.get("nodes").map(_.arr.toVector.map(n => Node(n.obj("var").str, n.obj("label").str))).getOrElse(Vector.empty), o.obj.get("edges").map(_.arr.toVector.map(e => Edge(e.obj("var").str, CommonUtils.normalizeRelLabel(e.obj("label").str), e.obj("src").str, e.obj("dst").str))).getOrElse(Vector.empty)); ConstraintObj(js.obj("id").str, js.obj.get("dataset").map(_.str).getOrElse("unk"), js.obj.get("type").map(_.str).getOrElse("GGD"), side(js("lhs")), side(js("rhs"))) }.toOption
    private def buildPattern(s: Side): String = { val n = s.nodes.map(n => s"(${n.varName}:${n.label})").mkString(", "); val e = s.edges.map(e => s"(${e.src})-[:${e.label}]->(${e.dst})").mkString(", "); if (e.isEmpty) n else s"$n, $e" }
    def printGroupStats(s: Session): Unit = s.readTransaction(new TransactionWork[Unit] { override def execute(tx: Transaction): Unit = { val res = tx.run("MATCH (n) WHERE exists(n.g_group) RETURN n.g_group AS gid, count(*) AS cnt ORDER BY cnt DESC"); println("\n[stats][g_group]"); while (res.hasNext) { val rec = res.next(); println(f"  ${rec.get("gid").asString()}%-20s -> ${rec.get("cnt").asLong()}%10d nodes") } } })
}