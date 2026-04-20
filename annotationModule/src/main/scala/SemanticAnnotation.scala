package annotationModule

import scala.io.Source
import scala.util.Try
import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future, Await}
import scala.concurrent.duration.Duration
import java.util.concurrent.Executors
import java.io.File

import org.neo4j.driver._
import com.typesafe.config.{Config, ConfigFactory}

final case class CNode(varName: String, label: String)
final case class CEdge(varName: String, label: String, src: String, dst: String)
final case class Side(nodes: Vector[CNode], edges: Vector[CEdge])
final case class ConstraintObj(id: String, dataset: String, ctype: String, lhs: Side, rhs: Side)
final case class Ann(gGroup: String, gGroupMerged: String, mergedKey: String)

object Shared {
  val UNMATCHED_GROUP      = "g_OTHER"
  val UNMATCHED_MERGED     = "gM:OTHER"
  val UNMATCHED_MERGED_KEY = "nodes[UNMATCHED]|edges[NONE]"
}

// ═══════════════════════════════════════════════════════════════════════════════
// SemanticAnnotation
//
// Correct storage semantics:
//   - gGroups        : list of all groups the node belongs to
//   - gGroupMerged   : ONE final merged group computed from full gGroups list
//   - mergedKey      : deterministic key computed from sorted gGroups
//
// Matching logic:
//   Constraints grouped by LHS signature — LHS walks once per group.
//   RHS walks once per constraint:
//     - Single anchor  → hop-by-hop walk anchored on that LHS var
//     - Multi-anchor   → smart query with fallback chain:
//                        1. sort anchors by id-set size (smallest first)
//                        2. pick first non-empty anchor as driver
//                        3. drop empty anchors from IN filter
//                        4. if ALL anchors empty → free walk (no anchor)
// ═══════════════════════════════════════════════════════════════════════════════

object SemanticAnnotation {

  val conf: Config = {
    val file = new File(System.getProperty("user.dir") + "/../conf/application.conf")
    if (file.exists()) ConfigFactory.parseFile(file).resolve() else ConfigFactory.load()
  }

  val parallelism: Int   = Try(conf.getInt("query-tuning.parallelism")).getOrElse(4)
  private val IDX_WAIT   = 60000L
  private val BATCH_SIZE = 1000
  private val HOP_BATCH  = 10000

  // ── Public API ─────────────────────────────────────────────────────────────

  def computeAnnotations(driver: Driver, dbName: String, constraints: Vector[ConstraintObj]): Unit = {
    val grouped   = constraints
      .filter(c => lhsSignature(c.lhs).nonEmpty)
      .groupBy(c => lhsSignature(c.lhs))
    val domMap    = buildDominanceMap(constraints)
    val annForSig = computeAnnForSig(constraints, domMap)

    println(s"[SemanticAnnotation] ${constraints.size} constraints → ${grouped.size} unique LHS groups")
    println(s"[SemanticAnnotation] parallelism=$parallelism")

    ensureIndexes(driver, dbName)
    runPhase(driver, dbName, grouped, annForSig)
    annotateUnmatched(driver, dbName)
    finalizeMergedGroups(driver, dbName)

    println("[SemanticAnnotation] Done. Multi-group memberships + single merged group stored in Neo4j.")
  }

  // ── Index management ───────────────────────────────────────────────────────

  private def ensureIndexes(driver: Driver, dbName: String): Unit = {
    val session = driver.session(SessionConfig.forDatabase(dbName))
    try {
      session.writeTransaction(new TransactionWork[Unit] {
        def execute(tx: Transaction): Unit = {
          tx.run("CREATE LOOKUP INDEX node_label_lookup IF NOT EXISTS FOR (n) ON EACH labels(n)")
          tx.run("CREATE LOOKUP INDEX rel_type_lookup IF NOT EXISTS FOR ()-[r]-() ON EACH type(r)")
        }
      })
      waitForIndexes(session)
      println("[SemanticAnnotation] Indexes ready.")
    } finally session.close()
  }

  private def waitForIndexes(session: Session): Unit = {
    val deadline = System.currentTimeMillis() + IDX_WAIT
    var ready    = false
    while (!ready && System.currentTimeMillis() < deadline) {
      val res     = session.run("SHOW INDEXES YIELD name, state")
      val pending = mutable.ArrayBuffer[String]()
      while (res.hasNext) {
        val r = res.next()
        if (r.get("state").asString() != "ONLINE") pending += r.get("name").asString()
      }
      if (pending.isEmpty) ready = true else Thread.sleep(2000)
    }
    if (!ready) throw new RuntimeException("[SemanticAnnotation] Indexes did not come ONLINE within 60s")
  }

  // ── Annotate unmatched nodes ───────────────────────────────────────────────

  private def annotateUnmatched(driver: Driver, dbName: String): Unit = {
    val session = driver.session(SessionConfig.forDatabase(dbName))
    try {
      session.writeTransaction(new TransactionWork[Unit] {
        def execute(tx: Transaction): Unit = {
          tx.run(
            """MATCH (n)
              |WHERE n.gGroups IS NULL OR size(n.gGroups) = 0
              |SET n.gGroups = [$gG]
              |""".stripMargin,
            Values.parameters("gG", Shared.UNMATCHED_GROUP)
          )
        }
      })
      println("[SemanticAnnotation] Unmatched nodes assigned gGroups = [g_OTHER].")
    } finally session.close()
  }

  // ── Single edge hop ────────────────────────────────────────────────────────

  private def executeHop(
    session: Session,
    edge: CEdge,
    labels: Map[String, String],
    anchorVar: String,
    anchorIds: Set[Long],
    collectSrc: Boolean
  ): (Set[Long], Set[Long]) = {

    import scala.collection.JavaConverters._

    val srcL      = labels.getOrElse(edge.src, edge.src)
    val dstL      = labels.getOrElse(edge.dst, edge.dst)
    val collected = mutable.Set[Long]()
    val frontier  = mutable.Set[Long]()

    def runBatch(batch: Vector[Long]): Unit = {
      val (cypher, params) = if (batch.isEmpty) {
        s"""MATCH (${edge.src}:$srcL)-[:${edge.label}]->(${edge.dst}:$dstL)
           |RETURN DISTINCT id(${edge.src}) AS srcId, id(${edge.dst}) AS dstId
           |""".stripMargin -> Values.parameters()
      } else {
        val (matchClause, srcReturn, dstReturn) = if (anchorVar == edge.src) {
          (s"MATCH ($anchorVar:$srcL)-[:${edge.label}]->(${edge.dst}:$dstL) WHERE id($anchorVar) = anchorId",
           s"id($anchorVar)", s"id(${edge.dst})")
        } else {
          (s"MATCH (${edge.src}:$srcL)-[:${edge.label}]->($anchorVar:$dstL) WHERE id($anchorVar) = anchorId",
           s"id(${edge.src})", s"id($anchorVar)")
        }
        s"""UNWIND $$ids AS anchorId
           |$matchClause
           |RETURN DISTINCT $srcReturn AS srcId, $dstReturn AS dstId
           |""".stripMargin ->
          Values.parameters("ids", batch.map(java.lang.Long.valueOf).asJava)
      }

      session.readTransaction(new TransactionWork[Unit] {
        def execute(tx: Transaction): Unit = {
          val res = tx.run(cypher, params)
          while (res.hasNext) {
            val r = res.next()
            if (!r.get("srcId").isNull && collectSrc) collected += r.get("srcId").asLong()
            if (!r.get("dstId").isNull) {
              collected += r.get("dstId").asLong()
              frontier  += r.get("dstId").asLong()
            }
          }
        }
      })
    }

    if (anchorIds.isEmpty) runBatch(Vector.empty)
    else anchorIds.toVector.grouped(HOP_BATCH).foreach(runBatch)

    (collected.toSet, frontier.toSet)
  }

  // ── Walk a pattern edge by edge ────────────────────────────────────────────

  private def walkPattern(
    session: Session,
    edges: Vector[CEdge],
    labels: Map[String, String],
    collectSrc: Boolean,
    initialFrontier: Set[Long] = Set.empty,
    initialFrontierVar: String = ""
  ): (Set[Long], Map[String, Set[Long]]) = {

    if (edges.isEmpty) return (Set.empty, Map.empty)

    val sorted      = topoSort(edges)
    val allIds      = mutable.Set[Long]()
    var frontier    = initialFrontier
    var frontierVar = initialFrontierVar
    val varIds      = mutable.Map[String, mutable.Set[Long]]()

    sorted.foreach { edge =>
      val anchorVar = if (frontierVar.isEmpty || frontierVar == edge.src) edge.src else edge.dst
      val (hopIds, newFrontier) = executeHop(
        session, edge, labels, anchorVar, frontier, collectSrc
      )

      allIds ++= hopIds

      val newVar = if (anchorVar == edge.src) edge.dst else edge.src
      if (collectSrc)
        varIds.getOrElseUpdate(anchorVar, mutable.Set[Long]()) ++= hopIds
      varIds.getOrElseUpdate(newVar, mutable.Set[Long]()) ++= newFrontier

      frontier    = newFrontier
      frontierVar = newVar
    }

    (allIds.toSet, varIds.map { case (k, v) => k -> v.toSet }.toMap)
  }

  // ── Smart Multi-anchor query ───────────────────────────────────────────────
  //
  // anchorVars and anchorIds passed in are ALREADY filtered to non-empty only.
  // The driving anchor is passed explicitly — chosen by the caller after
  // applying the fallback chain (smallest non-empty first).
  // ──────────────────────────────────────────────────────────────────────────

  private def executeMultiAnchorQuerySmart(
    session:       Session,
    rhsEdges:      Vector[CEdge],
    labels:        Map[String, String],
    anchorVars:    Vector[String],       // non-empty anchors only
    anchorIds:     Map[String, Set[Long]],
    drivingAnchor: String                // pre-chosen by caller
  ): Set[Long] = {

    import scala.collection.JavaConverters._

    if (rhsEdges.isEmpty || anchorVars.isEmpty) return Set.empty

    val collected = mutable.Set[Long]()
    val sorted    = topoSort(rhsEdges)
    val drivingIds = anchorIds.getOrElse(drivingAnchor, Set.empty[Long])

    if (drivingIds.isEmpty) return Set.empty

    val allVars: Vector[String] = sorted
      .flatMap(e => Seq(e.src, e.dst))
      .distinct

    val matchClause: String = {
      val sb   = new StringBuilder
      var prev = ""
      sorted.foreach { edge =>
        val srcL = labels.getOrElse(edge.src, edge.src)
        val dstL = labels.getOrElse(edge.dst, edge.dst)
        if (prev != edge.src) {
          if (sb.nonEmpty) sb.append(", ")
          sb.append(s"(${edge.src}:$srcL)")
        }
        sb.append(s"-[:${edge.label}]->(${edge.dst}:$dstL)")
        prev = edge.dst
      }
      sb.toString()
    }

    val drivingPredicate = s"id($drivingAnchor) = anchor_id"

    // Only non-empty anchors other than the driver go into IN filters.
    val otherPredicates = anchorVars
      .filterNot(_ == drivingAnchor)
      .map(v => s"id($v) IN $$${v}_ids")

    val whereClause =
      (drivingPredicate +: otherPredicates).mkString(" AND ")

    val returnClause: String = allVars.zipWithIndex
      .map { case (v, i) => s"id($v) AS r$i" }
      .mkString(", ")

    val cypher =
      s"""UNWIND $$driving_ids AS anchor_id
         |MATCH $matchClause
         |WHERE $whereClause
         |RETURN DISTINCT $returnClause
         |""".stripMargin

    println(s"[SemanticAnnotation]     smart-multi-anchor driver=$drivingAnchor size=${drivingIds.size}")

    drivingIds.toVector.grouped(HOP_BATCH).foreach { batch =>
      val paramMap = new java.util.HashMap[String, AnyRef]()
      paramMap.put("driving_ids", batch.map(java.lang.Long.valueOf).asJava)

      anchorVars.filterNot(_ == drivingAnchor).foreach { v =>
        paramMap.put(
          s"${v}_ids",
          anchorIds.getOrElse(v, Set.empty[Long]).toVector.map(java.lang.Long.valueOf).asJava
        )
      }

      session.readTransaction(new TransactionWork[Unit] {
        def execute(tx: Transaction): Unit = {
          val res = tx.run(cypher, paramMap)
          while (res.hasNext) {
            val row = res.next()
            allVars.zipWithIndex.foreach { case (_, i) =>
              val value = row.get(s"r$i")
              if (!value.isNull) collected += value.asLong()
            }
          }
        }
      })
    }

    collected.toSet
  }

  // ── Execution ──────────────────────────────────────────────────────────────

  private def runPhase(
    driver:    Driver,
    dbName:    String,
    grouped:   Map[String, Vector[ConstraintObj]],
    annForSig: Map[String, Ann]
  ): Unit = {

    implicit val ec: ExecutionContext =
      ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(parallelism))

    val futures = grouped.toVector.map { case (sig, group) =>
      Future {
        val t0           = System.currentTimeMillis()
        val ann          = annForSig.getOrElse(sig,
          Ann(Shared.UNMATCHED_GROUP, Shared.UNMATCHED_MERGED, Shared.UNMATCHED_MERGED_KEY))
        val labels       = group.flatMap(c => c.lhs.nodes ++ c.rhs.nodes)
          .map(n => n.varName -> n.label).toMap
        val readSession  = driver.session(SessionConfig.forDatabase(dbName))
        val writeSession = driver.session(SessionConfig.forDatabase(dbName))

        println(s"[SemanticAnnotation] GROUP '$sig' | ${group.size} constraints")

        try {
          val lhsEdges            = topoSort(group.head.lhs.edges)
          val lhsFirstVar         = if (lhsEdges.nonEmpty) lhsEdges.head.src else ""
          val (lhsIds, lhsVarIds) = walkPattern(
            readSession, lhsEdges, labels,
            collectSrc         = true,
            initialFrontier    = Set.empty,
            initialFrontierVar = lhsFirstVar
          )
          println(s"[SemanticAnnotation]   LHS [$sig] | ids=${lhsIds.size}")
          flushIds(writeSession, lhsIds, ann)

          group.foreach { c =>
            val lhsVarSet = c.lhs.nodes.map(_.varName).toSet

            val allRhsEdges = c.rhs.edges
              .filterNot(e => lhsVarSet(e.src) && lhsVarSet(e.dst))

            val anchorVars: Vector[String] = allRhsEdges
              .flatMap(e => Seq(e.src, e.dst))
              .filter(lhsVarSet.contains)
              .distinct

            anchorVars.size match {

              case 0 =>
                // No shared variables between LHS and RHS → free walk
                val rhsEdges = topoSort(allRhsEdges)
                if (rhsEdges.nonEmpty) {
                  val (rhsIds, _) = walkPattern(
                    readSession, rhsEdges, labels,
                    collectSrc         = true,
                    initialFrontier    = Set.empty,
                    initialFrontierVar = ""
                  )
                  println(s"[SemanticAnnotation]   RHS [${c.id}] | ids=${rhsIds.size} anchors=NONE")
                  flushIds(writeSession, rhsIds, ann)
                }

              case 1 =>
                // Single shared variable → hop-by-hop walk anchored on it
                val anchor         = anchorVars.head
                val anchorFrontier = lhsVarIds.getOrElse(anchor, Set.empty[Long])
                val rhsEdges       = topoSort(allRhsEdges)
                if (rhsEdges.nonEmpty) {
                  val (rhsIds, _) = walkPattern(
                    readSession, rhsEdges, labels,
                    collectSrc         = true,
                    initialFrontier    = anchorFrontier,
                    initialFrontierVar = anchor
                  )
                  println(s"[SemanticAnnotation]   RHS [${c.id}] | ids=${rhsIds.size} anchor=$anchor")
                  flushIds(writeSession, rhsIds, ann)
                }

              case _ =>
                // Multiple shared variables → smart multi-anchor query
                // with fallback chain:
                //   1. build full anchor → ids map
                //   2. sort by id-set size ascending (smallest first)
                //   3. walk down the list to find the first non-empty anchor → driver
                //   4. drop all empty anchors from the IN filter
                //   5. if ALL anchors are empty → fall back to free walk
                val rhsEdges = topoSort(allRhsEdges)
                if (rhsEdges.nonEmpty) {

                  val anchorIdMap: Map[String, Set[Long]] = anchorVars.map { v =>
                    v -> lhsVarIds.getOrElse(v, Set.empty[Long])
                  }.toMap

                  // Sort anchors smallest-first, then find first non-empty
                  val sortedAnchors: Vector[String] = anchorVars
                    .sortBy(v => anchorIdMap.getOrElse(v, Set.empty[Long]).size)

                  val drivingAnchorOpt: Option[String] = sortedAnchors
                    .find(v => anchorIdMap.getOrElse(v, Set.empty[Long]).nonEmpty)

                  drivingAnchorOpt match {

                    case None =>
                      // Every anchor set is empty → free walk, no constraints
                      println(
                        s"[SemanticAnnotation]   RHS [${c.id}] | " +
                        s"all ${anchorVars.size} anchors empty → free-walk fallback"
                      )
                      val (rhsIds, _) = walkPattern(
                        readSession, rhsEdges, labels,
                        collectSrc         = true,
                        initialFrontier    = Set.empty,
                        initialFrontierVar = ""
                      )
                      println(s"[SemanticAnnotation]   RHS [${c.id}] | ids=${rhsIds.size} free-walk fallback")
                      flushIds(writeSession, rhsIds, ann)

                    case Some(drivingAnchor) =>
                      // Keep only non-empty anchors — empty IN [] would kill results
                      val validAnchorMap: Map[String, Set[Long]] =
                        anchorIdMap.filter { case (_, ids) => ids.nonEmpty }

                      val validAnchorVars: Vector[String] =
                        sortedAnchors.filter(v => validAnchorMap.contains(v))

                      val skippedCount = anchorIdMap.size - validAnchorMap.size

                      println(
                        s"[SemanticAnnotation]   RHS [${c.id}] | multi-anchors=" +
                        anchorVars.map(v => s"$v=${anchorIdMap(v).size}").mkString(", ") +
                        (if (skippedCount > 0) s" | skipped-empty=$skippedCount" else "") +
                        s" | driver=$drivingAnchor"
                      )

                      val rhsIds = executeMultiAnchorQuerySmart(
                        readSession,
                        rhsEdges,
                        labels,
                        validAnchorVars,   // non-empty anchors only
                        validAnchorMap,
                        drivingAnchor      // pre-chosen smallest non-empty anchor
                      )
                      println(s"[SemanticAnnotation]   RHS [${c.id}] | ids=${rhsIds.size} smart-multi-anchor")
                      flushIds(writeSession, rhsIds, ann)
                  }
                }
            }
          }

        } finally {
          readSession.close()
          writeSession.close()
        }

        val elapsed = (System.currentTimeMillis() - t0) / 1000.0
        println(f"[SemanticAnnotation] GROUP DONE '$sig' | time=${elapsed}%.2fs")
      }
    }

    Await.result(Future.sequence(futures), Duration.Inf)
    ec.asInstanceOf[java.util.concurrent.ExecutorService].shutdown()
  }

  // ── Write IDs to Neo4j: accumulate multi-group memberships ────────────────

  private def flushIds(session: Session, ids: Set[Long], ann: Ann): Unit = {
    if (ids.isEmpty) return
    import scala.collection.JavaConverters._

    ids.toVector.grouped(BATCH_SIZE).foreach { batch =>
      val rows = batch.map { id =>
        val row = new java.util.HashMap[String, AnyRef]()
        row.put("nid", java.lang.Long.valueOf(id))
        row.put("gG",  ann.gGroup)
        row
      }

      session.writeTransaction(new TransactionWork[Unit] {
        def execute(tx: Transaction): Unit =
          tx.run(
            """UNWIND $rows AS row
              |MATCH (n) WHERE id(n) = row.nid
              |WITH n, row, coalesce(n.gGroups, []) AS oldGroups
              |WITH n, row,
              |     CASE
              |       WHEN row.gG IN oldGroups THEN oldGroups
              |       ELSE oldGroups + row.gG
              |     END AS newGroups
              |SET n.gGroups = newGroups
              |""".stripMargin,
            Values.parameters("rows", rows.asJava)
          )
      })
    }
  }

  // ── Finalize merged group from full group membership list ──────────────────

  private def finalizeMergedGroups(driver: Driver, dbName: String): Unit = {
    val readSession  = driver.session(SessionConfig.forDatabase(dbName))
    val writeSession = driver.session(SessionConfig.forDatabase(dbName))

    try {

      // ── Step 1: Build global frequency map (group → total node count) ──────
      val groupFreq = mutable.Map[String, Long]()

      readSession.readTransaction(new TransactionWork[Unit] {
        def execute(tx: Transaction): Unit = {
          val res = tx.run(
            """MATCH (n)
              |WHERE n.gGroups IS NOT NULL AND size(n.gGroups) > 0
              |UNWIND n.gGroups AS g
              |RETURN g, count(*) AS freq
              |""".stripMargin
          )
          while (res.hasNext) {
            val r = res.next()
            groupFreq(r.get("g").asString()) = r.get("freq").asLong()
          }
        }
      })

      println(s"[SemanticAnnotation] Group frequency map: ${groupFreq.size} groups.")

      // ── Step 2: Compute representative and merged group per node ────────────
      val rowsBuffer = mutable.ArrayBuffer[(Long, String, String, String)]()

      readSession.readTransaction(new TransactionWork[Unit] {
        def execute(tx: Transaction): Unit = {
          val res = tx.run(
            """MATCH (n)
              |WHERE n.gGroups IS NOT NULL AND size(n.gGroups) > 0
              |RETURN id(n) AS nid, n.gGroups AS gGroups
              |""".stripMargin
          )

          while (res.hasNext) {
            val r       = res.next()
            val nid     = r.get("nid").asLong()
            val groups  = {
              import scala.collection.JavaConverters._
              r.get("gGroups").asList((v: Value) => v.asString()).asScala.toVector
            }

            val distinctSortedGroups = groups.distinct.sorted

            // Most selective representative = group with fewest total members
            // minByOption is Scala 2.13+ so we use sortBy + headOption for 2.12
            val representativeGroup = distinctSortedGroups
              .filterNot(_ == Shared.UNMATCHED_GROUP)
              .sortBy(g => groupFreq.getOrElse(g, Long.MaxValue))
              .headOption
              .getOrElse(Shared.UNMATCHED_GROUP)

            val mergedKey =
              if (distinctSortedGroups == Vector(Shared.UNMATCHED_GROUP)) Shared.UNMATCHED_MERGED_KEY
              else distinctSortedGroups.mkString("|")

            val mergedGroup =
              if (distinctSortedGroups == Vector(Shared.UNMATCHED_GROUP)) Shared.UNMATCHED_MERGED
              else s"gM:${hash(mergedKey)}"

            rowsBuffer += ((nid, representativeGroup, mergedGroup, mergedKey))
          }
        }
      })

      rowsBuffer.toVector.grouped(BATCH_SIZE).foreach { batch =>
        import scala.collection.JavaConverters._
        val rows = batch.map { case (nid, gGroup, gGroupMerged, mergedKey) =>
          val row = new java.util.HashMap[String, AnyRef]()
          row.put("nid", java.lang.Long.valueOf(nid))
          row.put("gGroup", gGroup)
          row.put("gGroupMerged", gGroupMerged)
          row.put("mergedKey", mergedKey)
          row
        }

        writeSession.writeTransaction(new TransactionWork[Unit] {
          def execute(tx: Transaction): Unit = {
            tx.run(
              """UNWIND $rows AS row
                |MATCH (n) WHERE id(n) = row.nid
                |SET n.gGroup       = row.gGroup,
                |    n.gGroupMerged = row.gGroupMerged,
                |    n.mergedKey    = row.mergedKey
                |""".stripMargin,
              Values.parameters("rows", rows.asJava)
            )
          }
        })
      }

      println(s"[SemanticAnnotation] Final merged group computed for ${rowsBuffer.size} nodes.")
    } finally {
      readSession.close()
      writeSession.close()
    }
  }

  // ── Topological sort ───────────────────────────────────────────────────────

  private def topoSort(edges: Vector[CEdge]): Vector[CEdge] = {
    val dstSet    = edges.map(_.dst).toSet
    val available = mutable.Set[String]() ++ edges.map(_.src).filterNot(dstSet.contains)
    val sorted    = mutable.ArrayBuffer[CEdge]()
    val remaining = mutable.Queue[CEdge]() ++ edges
    while (remaining.nonEmpty) {
      val before = remaining.size
      val pass   = remaining.dequeueAll(_ => true)
      pass.foreach { e =>
        if (available(e.src)) { sorted += e; available += e.dst }
        else remaining.enqueue(e)
      }
      if (remaining.size == before) remaining.dequeueAll(_ => true).foreach(sorted += _)
    }
    sorted.toVector
  }

  // ── Signature, dominance, annotation ──────────────────────────────────────

  def lhsSignature(side: Side): String = {
    val v2l      = side.nodes.map(n => n.varName -> n.label).toMap
    val nodePart = side.nodes.map(_.label).distinct.sorted.mkString(",")
    val edgePart = side.edges
      .map(e => s"${v2l.getOrElse(e.src,e.src)}-${e.label}->${v2l.getOrElse(e.dst,e.dst)}")
      .distinct.sorted.mkString("|")
    if (nodePart.isEmpty && edgePart.isEmpty) "" else s"nodes[$nodePart]|edges[$edgePart]"
  }

  def buildDominanceMap(constraints: Vector[ConstraintObj]): Map[String, String] = {
    val sigs   = constraints.map(c => lhsSignature(c.lhs)).filter(_.nonEmpty).distinct.sortBy(_.length).reverse
    val dom    = mutable.Map[String, String]()
    for (i <- sigs.indices; j <- (i + 1) until sigs.length)
      if (sigs(i).contains(sigs(j))) dom(sigs(j)) = dom.getOrElse(sigs(i), sigs(i))
    dom.toMap
  }

  def computeAnnForSig(
    constraints: Vector[ConstraintObj],
    domMap: Map[String, String]
  ): Map[String, Ann] =
    constraints.map(c => lhsSignature(c.lhs)).filter(_.nonEmpty).distinct.map { sig =>
      val mKey = domMap.getOrElse(sig, sig)
      sig -> Ann(s"g:${hash(sig)}", s"gM:${hash(mKey)}", mKey)
    }.toMap

  def hash(s: String): String = f"${scala.util.hashing.MurmurHash3.stringHash(s)}%08x"

  // ── Constraint loader ──────────────────────────────────────────────────────

  def loadConstraints(path: String, echo: Boolean = false): Vector[ConstraintObj] = {
    val src = Source.fromFile(path)
    try {
      val lines  = src.getLines().filter(_.trim.startsWith("{")).toVector
      val parsed = lines.flatMap { line =>
        Try {
          val js = ujson.read(line)
          def parseSide(v: ujson.Value) = Side(
            v("nodes").arr.map(n => CNode(n("var").str, n("label").str)).toVector,
            v("edges").arr.map(e => CEdge(e("var").str, e("label").str, e("src").str, e("dst").str)).toVector
          )
          ConstraintObj(js("id").str, "LDBC", "GGD", parseSide(js("lhs")), parseSide(js("rhs")))
        }.toOption
      }
      if (echo) println(s"[load] Parsed ${parsed.size} constraints from $path")
      parsed
    } finally src.close()
  }
}
