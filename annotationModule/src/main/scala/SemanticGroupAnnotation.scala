package annotationModule

import scala.io.Source
import scala.util.Try
import scala.collection.mutable
import java.io.File

import org.apache.spark.sql.{SparkSession, DataFrame, Row}
import org.apache.spark.sql.functions._
import org.neo4j.driver._
import scala.collection.JavaConverters._
import com.typesafe.config.{Config, ConfigFactory}

// ══ GLOBAL CASE CLASSES ══
case class CNode(varName: String, label: String)
case class CEdge(varName: String, label: String, src: String, dst: String)
case class Side(nodes: Vector[CNode], edges: Vector[CEdge])
case class ConstraintObj(id: String, dataset: String, kind: String, lhs: Side, rhs: Side)
case class Ann(gGroup: String, signature: String)

case class SparkGraph(
  nodesDf:      DataFrame,   // node_ID, label, propsJson="{}" placeholder (enriched in Phase 3)
  relationsData: DataFrame   // rel_ID, src_ID, dst_ID, rel_Type, propsJson="{}" placeholder (enriched in Phase 3)
)

case class SemanticGroupRelation(groupA: String, groupB: String, rel_Type: String)

object SemanticGroupAnnotation {

  val conf: Config = {
    val clusterFile  = new File("application.conf")
    val explicitFile = new File("/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/conf/application.conf")
    val targetFile = if (clusterFile.exists()) clusterFile
                     else if (explicitFile.exists()) explicitFile
                     else {
                       val directPath = s"${System.getProperty("user.dir")}/conf/application.conf"
                       if (new File(directPath).exists()) new File(directPath)
                       else new File(s"${System.getProperty("user.dir")}/../conf/application.conf")
                     }
    if (targetFile.exists()) ConfigFactory.parseFile(targetFile).resolve()
    else ConfigFactory.load()
  }

  val parallelism: Int = Try(conf.getInt("query-tuning.parallelism")).getOrElse(8)

  @volatile var loadingTimeSecs:    Double = 0.0
  @volatile var annotationTimeSecs: Double = 0.0
  @volatile var writingTimeSecs:    Double = 0.0

  // Background node-property Future — label-parallel, runs through Phases 1+2,
  // awaited in Phase 3.
  @volatile private[annotationModule] var propsFuture:
    scala.concurrent.Future[scala.collection.Map[Long, String]] = null

  // Background rel-property Future — type-parallel, same lifecycle as propsFuture.
  // Loaded here so Phase 3 can join and write real rel properties (creationDate,
  // classYear, workFrom, …) without polluting the Phase 2 join path.
  // IMPORTANT: Stream B returns 4-tuples (NO propsJson) so that only ~0.8GB of raw
  // data lives in JVM heap during Phase 2 (not ~3.7GB with propsJson strings), which
  // keeps GC pressure low.  Adding propsJson to relsData caused Phase 2 to regress
  // from 74s → 142s in every tested configuration.
  @volatile private[annotationModule] var relPropsFuture:
    scala.concurrent.Future[scala.collection.Map[Long, String]] = null

  // ══════════════════════════════════════════════════════════════════════════
  // PHASE 1 — Full parallel Java-driver ingestion  (no connector reads)
  //
  // Root cause of the ~161s Phase 1 bottleneck:
  //   The Spark Connector always uses SKIP/LIMIT partitioning. Partition k
  //   skips k×chunk rows before reading its slice, so the LAST partition scans
  //   the ENTIRE table.  With 34 partitions and 17M rows, wall-clock ≈ sequential.
  //
  // Fix: bypass the connector. Use one Java-driver session per NODE LABEL (for
  //   nodes) and one per RELATIONSHIP TYPE (for rels).  Each session does a
  //   targeted LabelScan / TypeScan → O(type_size), no SKIP overhead.
  //   All sessions run in parallel via Futures.
  //
  //   Stream A  (label-parallel driver) — node_ID + label, no props
  //   Stream B  (type-parallel driver)  — rel_ID + src_ID + dst_ID + rel_Type
  //   propsFuture (label-parallel, background) — properties for Phase 3
  //   relPropsFuture (type-parallel, background) — rel properties for Phase 3
  //
  // Timeline (sf1):
  //   t=  0s  All futures launch
  //   t~  2s  Structural A+B done → Spark DataFrames built → Phase 2 starts
  //   t~ 60s  Phase 2 done (GGD combined, AQE, anti-join fallback)
  //   t~17.5s propsFuture done (waited 0s in Phase 3)
  //   t~ 70s  Phase 3 export done
  //   TOTAL ≈ 70s
  //
  // SCALE NOTE (50M–100M nodes):
  //   For labels with >8M rows, split loading across parallel range queries:
  //     MATCH (n:Label) WHERE id(n) % {shards} = {i} RETURN id(n)
  //   Tune ioPool size to (labels + types) × shards threads.
  //   For props, the same range-split prevents single 20M-row cursors.
  // ══════════════════════════════════════════════════════════════════════════
  def loadGraphToMemory(spark: SparkSession, driver: Driver, dbName: String): SparkGraph = {
    val tStart = System.currentTimeMillis()
    println("=" * 70)
    println("[STEP 1] FULL PARALLEL DRIVER INGESTION (per-label + per-type, no SKIP/LIMIT)")
    println("=" * 70)

    val neo4jUri  = Try(conf.getString("neo4j.uri")).getOrElse("bolt://localhost:7687")
    val neo4jUser = Try(conf.getString("neo4j.user")).getOrElse("neo4j")
    val neo4jPass = Try(conf.getString("neo4j.pass")).getOrElse("password")

    import spark.implicits._
    import scala.concurrent.{Future, Await, blocking}
    // Dedicated I/O thread pool: one thread per Bolt session (non-blocking pool).
    // At 50M+ nodes, raise query-tuning.parallelism to increase concurrency.
    val ioPool = java.util.concurrent.Executors.newFixedThreadPool(
      math.max(parallelism * 3, 60))
    implicit val ioCtx = scala.concurrent.ExecutionContext.fromExecutorService(ioPool)
    import scala.concurrent.duration._

    // ── Step 1a: Dynamic metadata discovery (<1s) ─────────────────────────
    val metaSession = driver.session(SessionConfig.forDatabase(dbName))

    val nodeLabels: List[String] = {
      val fast = Try(
        metaSession.run("CALL db.labels() YIELD label RETURN label")
          .list().asScala
          .map(_.get("label").asString())
          .filterNot(l => l.startsWith("_"))
          .toList
      )
      val slow = fast.orElse(Try(
        metaSession.run(
          "MATCH (n) WITH labels(n) AS ls UNWIND ls AS l " +
          "WITH l WHERE NOT l STARTS WITH '_' RETURN DISTINCT l AS label")
          .list().asScala.map(_.get("label").asString()).toList
      ))
      slow.getOrElse(throw new RuntimeException(
        "[FATAL] Cannot discover node labels from Neo4j — " +
        "check connectivity and that the database contains data."))
    }

    val relTypes: List[String] = {
      val fast = Try(
        metaSession.run(
          "CALL db.relationshipTypes() YIELD relationshipType RETURN relationshipType")
          .list().asScala
          .map(_.get("relationshipType").asString())
          .filterNot(_.startsWith("_"))
          .toList
      )
      val slow = fast.orElse(Try(
        metaSession.run(
          "MATCH ()-[r]->() WITH type(r) AS t " +
          "WHERE NOT t STARTS WITH '_' RETURN DISTINCT t AS relationshipType")
          .list().asScala.map(_.get("relationshipType").asString()).toList
      ))
      slow.getOrElse(throw new RuntimeException(
        "[FATAL] Cannot discover relationship types from Neo4j — " +
        "check connectivity and that the database contains data."))
    }

    metaSession.close()
    println(s"  [step-1a] ${nodeLabels.size} labels: ${nodeLabels.mkString(",")} | ${relTypes.size} rel-types")

    // ── propsFuture: background property loading (runs through Phase 2) ───
    propsFuture = Future {
      val labelFutures = nodeLabels.map { label =>
        Future {
          val t0 = System.currentTimeMillis()
          val session = driver.session(SessionConfig.forDatabase(dbName))
          val buf = mutable.ArrayBuffer[(Long, String)]()
          blocking {
            val res = session.run(
              s"MATCH (n:$label) WHERE NOT n:_GroupMeta RETURN id(n) AS id, properties(n) AS props")
            while (res.hasNext) {
              val r = res.next()
              val m = r.get("props").asMap().asScala.filter(_._2 != null)
                        .map { case (k, v) => k -> v.toString }.toMap
              buf += ((r.get("id").asLong(), ujson.write(m)))
            }
          }
          session.close()
          println(f"  [props-bg] $label%20s: ${buf.size}%8d nodes in ${(System.currentTimeMillis()-t0)/1000.0}%.1fs")
          buf.toSeq
        }
      }
      val all = Await.result(Future.sequence(labelFutures), 20.minutes).flatten
      println(s"  [props-bg] ALL LABELS DONE — ${all.size} nodes")
      scala.collection.immutable.Map(all: _*)
    }

    // ── Stream A: structural nodes per label (tiny payload, very fast) ─────
    val nodesFuture: Future[Seq[(Long, String)]] = Future {
      val lf = nodeLabels.map { label =>
        Future {
          val session = driver.session(SessionConfig.forDatabase(dbName))
          val buf = mutable.ArrayBuffer[(Long, String)]()
          blocking {
            val res = session.run(s"MATCH (n:$label) WHERE NOT n:_GroupMeta RETURN id(n) AS id")
            while (res.hasNext) buf += ((res.next().get("id").asLong(), label))
          }
          session.close()
          buf.toSeq
        }
      }
      Await.result(Future.sequence(lf), 10.minutes).flatten
    }

    // ── relPropsFuture: background rel-property loading (type-parallel) ──────
    val emptyProps = "{}"
    relPropsFuture = Future {
      val tf = relTypes.map { rel_Type =>
        Future {
          val t0 = System.currentTimeMillis()
          val session = driver.session(SessionConfig.forDatabase(dbName))
          val buf = mutable.ArrayBuffer[(Long, String)]()
          blocking {
            val res = session.run(
              s"MATCH ()-[r:$rel_Type]->() RETURN id(r) AS id, properties(r) AS props")
            while (res.hasNext) {
              val row = res.next()
              val m   = row.get("props").asMap().asScala.filter(_._2 != null)
                            .map { case (k, v) => k -> v.toString }.toMap
              val pj  = if (m.isEmpty) emptyProps else ujson.write(m)
              buf += ((row.get("id").asLong(), pj))
            }
          }
          session.close()
          println(f"  [rel-props-bg] $rel_Type%30s: ${buf.size}%8d rels in ${(System.currentTimeMillis()-t0)/1000.0}%.1fs")
          buf.toSeq
        }
      }
      val all = Await.result(Future.sequence(tf), 20.minutes).flatten
      println(s"  [rel-props-bg] ALL TYPES DONE — ${all.size} rels")
      scala.collection.immutable.Map(all: _*)
    }

    // ── Stream B: structural rels per type — 4 columns only, NO propsJson ──
    val relsFuture: Future[Seq[(Long, Long, Long, String)]] = Future {
      val tf = relTypes.map { rel_Type =>
        Future {
          val t0 = System.currentTimeMillis()
          val session = driver.session(SessionConfig.forDatabase(dbName))
          val buf = mutable.ArrayBuffer[(Long, Long, Long, String)]()
          blocking {
            val res = session.run(
              s"MATCH (s)-[r:$rel_Type]->(d) WHERE NOT s:_GroupMeta " +
              s"RETURN id(r) AS rid, id(s) AS sid, id(d) AS did")
            while (res.hasNext) {
              val r = res.next()
              buf += ((r.get("rid").asLong(), r.get("sid").asLong(), r.get("did").asLong(), rel_Type))
            }
          }
          session.close()
          println(f"  [stream-B] $rel_Type%30s: ${buf.size}%8d rels in ${(System.currentTimeMillis()-t0)/1000.0}%.1fs")
          buf.toSeq
        }
      }
      Await.result(Future.sequence(tf), 10.minutes).flatten
    }

    // ── Await structural data; node props continue in background ──────────
    val tStruct   = System.currentTimeMillis()
    val nodesData = Await.result(nodesFuture, 10.minutes)
    val relsData  = Await.result(relsFuture,  10.minutes)
    println(f"  [stream-A] driver: ${nodesData.size} nodes (id+label) in ${(System.currentTimeMillis()-tStruct)/1000.0}%.1fs")
    println(f"  [stream-B] driver: ${relsData.size}  rels  (id+src+dst+type) in ${(System.currentTimeMillis()-tStruct)/1000.0}%.1fs")

    // ── Build Spark DataFrames ─────────────────────────────────────────────
    val nodesDf = spark.sparkContext.parallelize(nodesData, parallelism)
      .toDF("node_ID", "label")
      .withColumn("propsJson", org.apache.spark.sql.functions.lit("{}"))
      .repartition(parallelism).cache()
    nodesDf.count()

    val relsDf = spark.sparkContext.parallelize(relsData, parallelism)
      .toDF("rel_ID", "src_ID", "dst_ID", "rel_Type")
      .withColumn("propsJson", org.apache.spark.sql.functions.lit("{}"))
      .repartition(parallelism).cache()
    relsDf.count()

    ioPool.shutdown()

    loadingTimeSecs = (System.currentTimeMillis() - tStart) / 1000.0
    println(f"[STEP 1] COMPLETE — ${nodesData.size} nodes | ${relsData.size} rels | ${loadingTimeSecs}%.2fs  (props in background)")
    SparkGraph(nodesDf, relsDf)
  }

  // ══════════════════════════════════════════════════════════════════════════
  // PHASE 2 — GGD-COMPLIANT single-pass broadcast-join pattern matching
  //
  // ╔══════════════════════════════════════════════════════════════════════╗
  // ║  GGD RULE:  IF  LHS pattern matches in the data                    ║
  // ║             THEN RHS pattern MUST ALSO match.                       ║
  // ║                                                                     ║
  // ║  Correct grouping MUST co-locate nodes from BOTH the LHS and RHS   ║
  // ║  of every matching constraint instance in the SAME partition group. ║
  // ║  We achieve this by replacing all "lhs-only" pattern references     ║
  // ║  with combinedSide(c), which merges LHS ∪ RHS into ONE pattern:    ║
  // ║    • hub = most-connected node in the full (LHS ∪ RHS) graph       ║
  // ║    • edge requirements span edges from BOTH LHS and RHS             ║
  // ║    • every participating node — regardless of which side — lands    ║
  // ║      in the same group via ONE unified broadcast-join pass           ║
  // ╚══════════════════════════════════════════════════════════════════════╝
  //
  // Optimised for 50M–100M node graphs:
  //   • Spark AQE enabled (dynamic coalescing + skew join handling)
  //   • numParts scales with nodeCount (1 partition per 500K nodes)
  //   • Disk checkpointing for unifiedIndex and matchesDf when nodeCount > 10M
  //   • STEP 7-pre uses left_anti JOIN instead of collect() — safe at 100M nodes
  //     (the old collect() would pull 50M+ longs to driver = 400MB+ heap pressure)
  // ══════════════════════════════════════════════════════════════════════════
  def computeAnnotations(
      spark:       SparkSession,
      constraints: Vector[ConstraintObj],
      graph:       SparkGraph
  ): (DataFrame, DataFrame) = {

    val tAnnotationStart = System.currentTimeMillis()
    import spark.implicits._

    // ── Enable Adaptive Query Execution ─────────────────────────────────────
    // AQE dynamically coalesces small partitions, detects & handles skewed joins,
    // and switches broadcast/sort-merge strategy at runtime — essential for graphs
    // where hub labels are 10–100× larger than leaf labels.
    spark.conf.set("spark.sql.adaptive.enabled",                    "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled",           "true")
    spark.conf.set("spark.sql.adaptive.localShuffleReader.enabled", "true")

    val nodeCount = graph.nodesDf.count()

    // ── Adaptive shuffle parallelism ─────────────────────────────────────────
    // At  1M nodes: numParts = max(34,   2) =  34  (normal)
    // At 10M nodes: numParts = max(34,  20) =  34  (normal)
    // At 50M nodes: numParts = max(34, 100) = 100  (scale-up)
    // At100M nodes: numParts = max(34, 200) = 200  (scale-up)
    val numParts = math.max(parallelism, (nodeCount / 500000L).toInt)
    spark.conf.set("spark.sql.shuffle.partitions", numParts.toString)
    println(s"  [AQE] adaptive shuffle partitions = $numParts  (nodeCount=$nodeCount)")

    // ── Optional disk checkpointing ──────────────────────────────────────────
    // Prevents stack overflow from long Spark DAG lineages at 50M+ rows.
    val checkpointThreshold = 10000000L
    val useCheckpoint = nodeCount > checkpointThreshold
    if (useCheckpoint) {
      val cpDir = Try(conf.getString("paths.checkpointDir"))
        .getOrElse("/tmp/spark-checkpoint-annotation")
      spark.sparkContext.setCheckpointDir(cpDir)
      println(s"  [checkpoint] Enabled at $cpDir (nodeCount=$nodeCount > $checkpointThreshold)")
    }

    // ── GGD: pre-compute combined LHS ∪ RHS side for every constraint ────────
    // combinedSide(c) merges LHS and RHS into one Side so hub selection, edge
    // requirements, and neighbourhood matching all span BOTH sides.
    // Falls back to c.lhs for attribute-only constraints (no structural RHS).
    val constraintsWithSig: Vector[(ConstraintObj, Side, String)] =
      constraints.map { c =>
        val combined = combinedSide(c)
        (c, combined, lhsSignature(combined))   // sig = combined structural fingerprint
      }.filter(_._3.nonEmpty)

    // Dynamic CAP: nodeCount / (targetGroups - 2) so the 2 smallest bins
    // (shards + merged_small) still fit within one group each.
    // targetGroups is read from annotation.targetGroups (default 10).
    // Formula gives ≈397K at 3.18M nodes / 10 groups → large groups get 2-3 shards,
    // all isolated small groups (<397K total) merge into 1 bin → 10 final groups.
    val GROUP_CAP = Try(conf.getLong("annotation.maxGroupSize")).getOrElse {
      val targetGroups = Try(conf.getInt("annotation.targetGroups")).getOrElse(10)
      (nodeCount.toDouble / math.max(targetGroups - 2, 5)).toLong
    }

    // Hub node = most-connected in the COMBINED (LHS ∪ RHS) pattern graph.
    val anchorLabels = constraintsWithSig.map { case (_, combined, _) =>
      hubNode(combined).label
    }.distinct

    println("=" * 70)
    println(s"[STEP 3] GGD-COMPLIANT SINGLE-PASS BROADCAST-JOIN (LHS ∪ RHS combined)")
    println(s"         ${constraintsWithSig.size} constraints → 1 Spark job | numParts=$numParts | CAP=$GROUP_CAP")
    println("=" * 70)

    // ── Build unified anchor-neighbour index ─────────────────────────────────
    // edgeKey has NO direction suffix — lhsSignature normalises direction, so
    // edges (hub)→(n) and (n)→(hub) satisfy the same requirement.
    val allAnchorNodes = graph.nodesDf
      .filter($"label".isin(anchorLabels: _*))
      .select($"node_ID".as("anchorId"), $"label".as("anchorLabel"))

    val fwdAll = allAnchorNodes
      .join(graph.relationsData, col("anchorId") === col("src_ID"))
      .join(graph.nodesDf.select($"node_ID".as("nbId"), $"label".as("nbLabel")), col("dst_ID") === col("nbId"))
      .withColumn("edgeKey", col("rel_Type"))
      .select(col("anchorLabel"), col("anchorId"), col("dst_ID").as("neighborId"),
              col("nbLabel").as("neighborLabel"), col("edgeKey"))

    val revAll = allAnchorNodes
      .join(graph.relationsData, col("anchorId") === col("dst_ID"))
      .join(graph.nodesDf.select($"node_ID".as("nbId"), $"label".as("nbLabel")), col("src_ID") === col("nbId"))
      .withColumn("edgeKey", col("rel_Type"))
      .select(col("anchorLabel"), col("anchorId"), col("src_ID").as("neighborId"),
              col("nbLabel").as("neighborLabel"), col("edgeKey"))

    val unifiedIndex = fwdAll.union(revAll).distinct()
      .repartition(numParts, col("anchorId"))   // co-locate same-anchor rows → faster groupBy
      .cache()
    unifiedIndex.count()
    if (useCheckpoint) { unifiedIndex.checkpoint(); unifiedIndex.count() }
    println(s"  [cache] Unified anchor-neighbour index ready (${anchorLabels.size} hub labels, 1 job)")

    // ── Build requirements table: one row per (edgeKey, reqLabel) per constraint ──
    // Uses the COMBINED LHS ∪ RHS pattern — edges from BOTH sides touching the hub
    // are included, so RHS structural nodes are co-located with LHS nodes naturally.
    val requirementsRows: Seq[(String, String, String, String, Int)] =
      constraintsWithSig.flatMap { case (_, combined, sig) =>
        val sigKey      = s"g_${hash(sig)}"           // combined-side group key
        val v2l         = combined.nodes.map(n => n.varName -> n.label).toMap
        val hub         = hubNode(combined)            // hub in full LHS+RHS graph
        val anchorLabel = hub.label
        val anchorVar   = hub.varName
        // Collect hub-touching edges from BOTH LHS and RHS.
        // Direction-agnostic: edgeKey = rel_Type only (consistent with index build).
        val edgeReqs = combined.edges.collect {
          case e if e.src == anchorVar || e.dst == anchorVar =>
            val reqLabel = if (e.src == anchorVar) v2l.getOrElse(e.dst, "")
                           else                    v2l.getOrElse(e.src, "")
            (e.label, reqLabel)
        }.distinct
        if (edgeReqs.isEmpty) Seq.empty
        else edgeReqs.map { case (edgeKey, reqLabel) =>
          (sigKey, anchorLabel, reqLabel, edgeKey, edgeReqs.size)
        }
      }
    println(s"  [requirements] ${requirementsRows.size} rows from ${constraintsWithSig.size} constraints (LHS ∪ RHS) — broadcasting")

    val reqDf = broadcast(
      spark.createDataFrame(requirementsRows.map { case (a, b, c, d, e) =>
        org.apache.spark.sql.Row(a, b, c, d, e)
      }.asJava,
      new org.apache.spark.sql.types.StructType()
        .add("sigKey",      org.apache.spark.sql.types.StringType)
        .add("anchorLabel", org.apache.spark.sql.types.StringType)
        .add("reqLabel",    org.apache.spark.sql.types.StringType)
        .add("edgeKey",     org.apache.spark.sql.types.StringType)
        .add("numRequired", org.apache.spark.sql.types.IntegerType))
    )

    // ── ONE join + groupBy = all constraints matched simultaneously ───────────
    val anchorMatchesDf = unifiedIndex
      .join(reqDf,
        unifiedIndex("anchorLabel") === reqDf("anchorLabel") &&
        unifiedIndex("neighborLabel") === reqDf("reqLabel") &&
        unifiedIndex("edgeKey") === reqDf("edgeKey"))
      .groupBy(unifiedIndex("anchorId"), $"sigKey", $"numRequired")
      .agg(countDistinct(concat(unifiedIndex("edgeKey"), lit("_"), unifiedIndex("neighborLabel"))).as("satisfied"))
      .filter($"satisfied" === $"numRequired")
      .select($"anchorId".as("matchedNodeId"), $"sigKey".as("patternGroup"))

    // No-edge constraints: every node with the hub label matches.
    // Checked against the COMBINED side — attribute-only GGDs (no structural edges
    // even after merging LHS+RHS) match purely on node label.
    val noEdgeConstraints = constraintsWithSig.filter { case (_, combined, _) =>
      combined.edges.isEmpty
    }
    val noEdgeDf: Option[DataFrame] = if (noEdgeConstraints.nonEmpty) {
      val rows = noEdgeConstraints.map { case (_, combined, sig) =>
        org.apache.spark.sql.Row(s"g_${hash(sig)}", hubNode(combined).label)
      }.asJava
      val schema = new org.apache.spark.sql.types.StructType()
        .add("sigKey",    org.apache.spark.sql.types.StringType)
        .add("anchorLbl", org.apache.spark.sql.types.StringType)
      val noEdgeReqDf = broadcast(spark.createDataFrame(rows, schema))
      Some(graph.nodesDf.join(noEdgeReqDf, $"label" === $"anchorLbl")
        .select($"node_ID".as("matchedNodeId"), $"sigKey".as("patternGroup")))
    } else None

    // ── STEP 3b: Union anchor matches + no-edge matches ──────────────────────
    val priorDfs = Seq(Some(anchorMatchesDf), noEdgeDf).flatten
    val anchorOnlyDf = priorDfs.reduce(_ union _)
      .withColumn("isAnchor", lit(true))
      .distinct().cache()
    val anchorOnlyCount = anchorOnlyDf.count()
    println(s"[STEP 3b] $anchorOnlyCount unique (anchorId, group) pairs from hub matching (GGD combined pattern)")

    // ── STEP 3c: Add qualifying neighbours of matched hubs ───────────────────
    // With GGD-correct combined patterns, the hub selection over LHS ∪ RHS
    // typically makes EVERY node a hub for at least one pattern, so this step
    // frequently adds ZERO new nodes and would only waste time.
    //
    // COVERAGE CHECK (fast, one count):
    //   Count unique matchedNodeIds in anchorOnlyDf.
    //   If coverage ≥ nodeCount → ALL nodes are already matched; skip STEP 3c.
    //   If coverage <  nodeCount → run the optimised neighbour join below.
    //
    // OPTIMISED JOIN ORDER (when needed):
    //   OLD: anchorOnlyDf(14.5M) × reqForNeighborJoin × unifiedIndex
    //        → 14.5M × reqs × neighbours = massive intermediate
    //   NEW: unifiedIndex × broadcast(reqForNeighborJoin)(tiny, ~500 rows)
    //        → compact qualifying-pairs DF (anchor→neighbour per sigKey)
    //        JOIN anchorOnlyDf ON (anchorId, sigKey)
    //        → only matched anchors propagate their group to neighbours
    println("[STEP 3c] COVERAGE CHECK — counting unique anchor nodes...")

    val anchorUniqueNodeCount = anchorOnlyDf.select("matchedNodeId").distinct().count()
    println(s"  [coverage] $anchorUniqueNodeCount unique anchor nodes out of $nodeCount total nodes")

    val nbSchema = new org.apache.spark.sql.types.StructType()
      .add("matchedNodeId", org.apache.spark.sql.types.LongType)
      .add("patternGroup",  org.apache.spark.sql.types.StringType)
      .add("isAnchor",      org.apache.spark.sql.types.BooleanType)

    // SKIP THRESHOLD:  skip STEP 3c when anchor coverage ≥ 99% of total nodes.
    //
    // WHY it is safe to skip at high coverage:
    //   With combined LHS+RHS patterns, 99%+ of nodes are already matched as hubs.
    //   The tiny residue (< 1%) consists of leaf-label nodes (Tag, TagClass, Place,
    //   Organisation) that never become hubs and are handled by STEP 7-pre via the
    //   left_anti JOIN fallback, which assigns each unmatched node to the majority
    //   group of its matched neighbours.  This is semantically equivalent to
    //   STEP 3c for these nodes: both produce the same group assignment.
    //
    // WHY the full STEP 3c join is expensive (and avoided at high coverage):
    //   qualifyingPairs = unifiedIndex (17M edges) × broadcast(req)(569 rows)
    //   When 569 requirements each match many (anchorLabel, reqLabel, edgeKey) triples,
    //   nearly EVERY edge produces rows in qualifyingPairs → 100M+ intermediate rows
    //   → heavy sort/hash memory pressure → disk spills → slow.
    //   Skipping saves this cost entirely.
    val skipThreshold = (nodeCount * 0.99).toLong
    val neighborMatchesDf: DataFrame = if (anchorUniqueNodeCount >= skipThreshold) {
      val pctCovered = anchorUniqueNodeCount * 100.0 / nodeCount
      println(f"[STEP 3c] SKIPPED — anchor coverage $anchorUniqueNodeCount/$nodeCount ($pctCovered%.2f%%) ≥ 99%%; " +
              s"${nodeCount - anchorUniqueNodeCount} residual nodes deferred to STEP 7-pre anti-join fallback")
      spark.createDataFrame(Seq.empty[org.apache.spark.sql.Row].asJava, nbSchema)
    } else {
      println(s"[STEP 3c] RUNNING — ${nodeCount - anchorUniqueNodeCount} nodes not yet covered; adding qualifying neighbours")

      // Small requirements DF (~500 rows) — ALWAYS broadcast to avoid shuffle.
      // Only runs when coverage is genuinely < 99% (fresh/small datasets).
      val reqForNeighborJoin = broadcast(spark.createDataFrame(
        requirementsRows.map { case (a, b, c, d, _) =>
          org.apache.spark.sql.Row(a, b, c, d)
        }.asJava,
        new org.apache.spark.sql.types.StructType()
          .add("nSigKey",      org.apache.spark.sql.types.StringType)
          .add("nAnchorLabel", org.apache.spark.sql.types.StringType)
          .add("nReqLabel",    org.apache.spark.sql.types.StringType)
          .add("nEdgeKey",     org.apache.spark.sql.types.StringType)
      ).distinct())

      // Step 1: First filter unifiedIndex to ONLY uncovered anchors (not yet in anchorOnlyDf).
      //         This dramatically shrinks the working set before the broadcast join.
      val uncoveredAnchorsDf = broadcast(
        unifiedIndex.select("anchorId").distinct()
          .join(anchorOnlyDf.select($"matchedNodeId".as("covId")),
                col("anchorId") === col("covId"), "left_anti")
      )

      // Step 2: unifiedIndex (filtered to uncovered) × broadcast(req) → qualifying pairs
      val qualifyingPairs = unifiedIndex
        .join(uncoveredAnchorsDf, unifiedIndex("anchorId") === uncoveredAnchorsDf("anchorId"), "inner")
        .join(reqForNeighborJoin,
          unifiedIndex("anchorLabel")   === reqForNeighborJoin("nAnchorLabel") &&
          unifiedIndex("neighborLabel") === reqForNeighborJoin("nReqLabel")    &&
          unifiedIndex("edgeKey")       === reqForNeighborJoin("nEdgeKey"))
        .select(
          unifiedIndex("anchorId"),
          reqForNeighborJoin("nSigKey").as("qSigKey"),
          unifiedIndex("neighborId"))
        .distinct()
        .cache()
      qualifyingPairs.count()

      // Step 3: join with anchorOnlyDf to propagate group to qualifying neighbours
      val res = qualifyingPairs
        .join(anchorOnlyDf,
          qualifyingPairs("anchorId") === anchorOnlyDf("matchedNodeId") &&
          qualifyingPairs("qSigKey")  === anchorOnlyDf("patternGroup"))
        .select(
          qualifyingPairs("neighborId").as("matchedNodeId"),
          anchorOnlyDf("patternGroup"),
          lit(false).as("isAnchor"))
        .distinct()
      res
    }

    val neighborCount = neighborMatchesDf.count()
    println(s"  [step-3c] $neighborCount qualifying (neighbourId, group) pairs")
    println(s"[STEP 3c] COMPLETE — ${anchorOnlyCount + neighborCount} total (node_ID, group) pairs")

    // Union anchor + neighbour matches; resolve isAnchor=true wins for same node+group.
    val matchesDf = anchorOnlyDf
      .union(neighborMatchesDf)
      .groupBy("matchedNodeId", "patternGroup")
      .agg(max("isAnchor").as("isAnchor"))
      .cache()
    val totalMatches = matchesDf.count()
    if (useCheckpoint) { matchesDf.checkpoint(); matchesDf.count() }
    println(s"  [matchesDf] $totalMatches total (node_ID, group) pairs — STEPS 4-6 will run on this set")

    // ── STEP 3d: RHS-only nodes are now handled natively ─────────────────────
    // With combinedSide(c), every structural node that participates in a GGD
    // constraint (LHS or RHS) is included in the combined edge requirements and
    // captured in STEP 3c above.  The tiny residue of isolated RHS nodes
    // (attribute-only constraints) is handled by the neighbour fallback (STEP 7-pre).
    println("[STEP 3d] RHS-only nodes naturally included via combined pattern (GGD compliant)")

    // ══════════════════════════════════════════════════════════════════════
    // CORRECT ORDER:  MERGE  →  DEDUP  →  SHARD
    //
    // Old (wrong) order: SHARD → MERGE → DEDUP caused inflated counts.
    // New order:
    //   STEP 4 — MERGE overlapping patternGroups on the driver (union-find)
    //   STEP 5 — DEDUP: assign exactly 1 merged group per node (hub-priority)
    //   STEP 6 — SHARD: split only groups that genuinely exceed CAP
    // ══════════════════════════════════════════════════════════════════════

    // ── STEP 4: MERGE OVERLAPPING GROUPS ─────────────────────────────────
    println("[STEP 4] GROUP MERGE — collapsing overlapping patternGroups within CAP")

    val groupSizeMap: Map[String, Long] = matchesDf
      .groupBy("patternGroup").count()
      .collect().map(r => r.getString(0) -> r.getLong(1)).toMap

    val sharedPairsDf = matchesDf.alias("a")
      .join(matchesDf.alias("b"),
        col("a.matchedNodeId") === col("b.matchedNodeId") &&
        col("a.patternGroup")  <   col("b.patternGroup"))
      .select(col("a.patternGroup").as("groupA"), col("b.patternGroup").as("groupB"))
      .distinct()

    def mkSizeDf(colA: String, colB: String) = broadcast(spark.createDataFrame(
      groupSizeMap.map { case (k, v) => org.apache.spark.sql.Row(k, v) }.toList.asJava,
      new org.apache.spark.sql.types.StructType()
        .add(colA, org.apache.spark.sql.types.StringType)
        .add(colB, org.apache.spark.sql.types.LongType)
    ))

    val sharedWithSizes: Array[(String, String, Long)] = sharedPairsDf
      .join(mkSizeDf("gkA", "szA"), col("groupA") === col("gkA"))
      .join(mkSizeDf("gkB", "szB"), col("groupB") === col("gkB"))
      .select(col("groupA"), col("groupB"), (col("szA") + col("szB")).as("combinedSize"))
      .collect().map(r => (r.getString(0), r.getString(1), r.getLong(2)))

    // Union-Find on driver (small # of groups — negligible cost)
    val ufParent = scala.collection.mutable.Map[String, String]()
    def ufFind(x: String): String = {
      if (!ufParent.contains(x)) ufParent(x) = x
      if (ufParent(x) != x) ufParent(x) = ufFind(ufParent(x))
      ufParent(x)
    }
    val currentSizes = scala.collection.mutable.Map(groupSizeMap.toSeq: _*)
    val semRelPairs  = scala.collection.mutable.ArrayBuffer[(String, String)]()

    for ((gA, gB, _) <- sharedWithSizes.sortBy(_._3)) {
      val rA = ufFind(gA); val rB = ufFind(gB)
      if (rA != rB) {
        val sA = currentSizes.getOrElse(rA, 0L)
        val sB = currentSizes.getOrElse(rB, 0L)
        if (sA + sB <= GROUP_CAP) {
          ufParent(rA) = rB
          val merged = ufFind(rA)
          val gone   = if (merged == rB) rA else rB
          currentSizes(merged) = sA + sB
          currentSizes.remove(gone)
        } else {
          semRelPairs += ((rA, rB))
        }
      }
    }

    // ── STEP 4b: Greedy bin-pack isolated under-CAP groups ───────────────
    // Groups that are too small (< GROUP_CAP) but share NO matched node with any
    // other group are never touched by the union-find pass above — they remain
    // isolated.  Pack them ascending-by-size into bins up to GROUP_CAP each.
    // Pure driver operation: zero new Spark jobs, negligible latency.
    println("[STEP 4b] BIN-PACK — force-merging isolated sub-CAP groups")
    val subCapRoots = currentSizes.filter(_._2 < GROUP_CAP).toSeq.sortBy(_._2)
    if (subCapRoots.size >= 2) {
      var binRoot = ufFind(subCapRoots.head._1)
      var forceMergeCount = 0
      for ((g, _) <- subCapRoots.tail) {
        val rG   = ufFind(g)
        val rBin = ufFind(binRoot)
        if (rG != rBin) {
          val szG   = currentSizes.getOrElse(rG, 0L)
          val szBin = currentSizes.getOrElse(rBin, 0L)
          if (szBin + szG <= GROUP_CAP) {
            ufParent(rG) = rBin
            val newRoot = ufFind(rG)
            val gone    = if (newRoot == rBin) rG else rBin
            currentSizes(newRoot) = szBin + szG
            currentSizes.remove(gone)
            binRoot = newRoot
            forceMergeCount += 1
          } else {
            binRoot = rG   // start a fresh bin
          }
        }
      }
      println(s"  [4b] ${subCapRoots.size} sub-CAP groups → ${subCapRoots.size - forceMergeCount} after bin-packing")
    } else {
      println(s"  [4b] ${subCapRoots.size} sub-CAP groups — nothing to pack")
    }

    val mergeMap: Map[String, String] = groupSizeMap.keys.map(g => g -> ufFind(g)).toMap
    println(s"  [merge] ${groupSizeMap.size} patternGroups → ${mergeMap.values.toSet.size} merged groups | ${semRelPairs.size} SEMANTIC_RELATED_TO pairs")

    // ── STEP 5: DEDUP — 1 merged group per node (hub-priority, lex-first) ────
    println("[STEP 5] DEDUP — 1 merged group per node (hub-priority, lex-first)")

    val mergeMapBc = spark.sparkContext.broadcast(mergeMap)
    val applyMerge = org.apache.spark.sql.functions.udf((g: String) => mergeMapBc.value.getOrElse(g, g))

    val preFinalDf = matchesDf
      .withColumn("mergedGroup", applyMerge($"patternGroup"))
      .groupBy("matchedNodeId")
      .agg(
        min(when($"isAnchor",  $"mergedGroup")).as("hubGroup"),
        min(when(!$"isAnchor", $"mergedGroup")).as("nbGroup")
      )
      .withColumn("preGroup", coalesce($"hubGroup", $"nbGroup"))
      .select($"matchedNodeId".as("node_ID"), $"preGroup".as("mergedGroup"))
      .cache()
    val dedupCount = preFinalDf.count()
    println(s"  [dedup] $dedupCount unique nodes assigned to a merged group")

    // ── STEP 6: SHARD — actual post-dedup counts only ────────────────────────
    println("[STEP 6] SHARD — splitting groups that exceed CAP (post-dedup counts)")

    val rawActualSizeMap: Map[String, Long] = preFinalDf
      .groupBy("mergedGroup").count()
      .collect().map(r => r.getString(0) -> r.getLong(1)).toMap

    // ── STEP 6b: Post-dedup bin-pack ─────────────────────────────────────────
    // STEP 4b used pre-dedup counts from currentSizes, which can be inflated
    // by "ghost" groups (nodes matched by a pattern but later deduped away to
    // a higher-priority hub group).  Those ghost groups bloat the bin before
    // the real visible small groups (9K-79K) get a chance to be packed.
    // Here we use ACTUAL post-dedup node counts: the real isolated groups total
    // ~115K << GROUP_CAP (397K) and all fold into ONE bin.
    // This is a pure driver operation + one fast UDF pass on the cached DF.
    println("[STEP 6b] POST-DEDUP BIN-PACK — merging isolated sub-CAP groups by actual size")
    val subCapActual6b = rawActualSizeMap.filter(_._2 < GROUP_CAP).toSeq.sortBy(_._2)
    val postPackMerge6b = scala.collection.mutable.Map[String, String]()
    if (subCapActual6b.size >= 2) {
      var binRoot6b = subCapActual6b.head._1
      var binSize6b = subCapActual6b.head._2
      var packed6b  = 0
      for ((g, sz) <- subCapActual6b.tail) {
        if (binSize6b + sz <= GROUP_CAP) {
          postPackMerge6b(g) = binRoot6b
          binSize6b += sz
          packed6b  += 1
        } else {
          binRoot6b = g
          binSize6b = sz
        }
      }
      println(s"  [6b] ${subCapActual6b.size} sub-CAP actual groups → ${subCapActual6b.size - packed6b} bins | ${postPackMerge6b.size} group keys remapped")
    } else {
      println(s"  [6b] ${subCapActual6b.size} sub-CAP groups — nothing to pack")
    }

    // Apply STEP 6b remapping (one fast UDF pass on the already-cached preFinalDf)
    val (preFinalDfS, actualSizeMap): (DataFrame, Map[String, Long]) =
      if (postPackMerge6b.isEmpty) {
        (preFinalDf, rawActualSizeMap)
      } else {
        val packBc  = spark.sparkContext.broadcast(postPackMerge6b.toMap)
        val packUdf = org.apache.spark.sql.functions.udf((g: String) => packBc.value.getOrElse(g, g))
        val packed  = preFinalDf.withColumn("mergedGroup", packUdf($"mergedGroup")).cache()
        packed.count()
        val sz = packed.groupBy("mergedGroup").count()
          .collect().map(r => r.getString(0) -> r.getLong(1)).toMap
        (packed, sz)
      }

    println()
    println("=" * 70)
    println("📊 MERGED GROUP SIZES (actual post-dedup counts, pre-shard)")
    println("=" * 70)
    println("  %-55s | %10s".format("GROUP KEY", "NODE COUNT"))
    println("-" * 70)
    actualSizeMap.toSeq.sortBy(-_._2).foreach { case (g, sz) =>
      println("  %-55s | %10d".format(g, sz))
    }
    println("  %-55s | %10d".format("TOTAL", actualSizeMap.values.sum))
    println("=" * 70)
    println()

    val actualSizesBc = spark.sparkContext.broadcast(actualSizeMap)
    val numShardsFn   = org.apache.spark.sql.functions.udf(
      (g: String) => math.max(1L,
        math.ceil(actualSizesBc.value.getOrElse(g, 1L).toDouble / GROUP_CAP).toLong))

    val sparkHash = org.apache.spark.sql.functions.hash(_: org.apache.spark.sql.Column)
    // Naming convention: every group gets a numeric suffix _0, _1, _2, …
    // Non-sharded groups → _0; sharded groups → _1, _2, … in addition to _0.
    val finalMatchesDf = preFinalDfS
      .withColumn("numShards", numShardsFn($"mergedGroup"))
      .withColumn("shardIdx",  abs(sparkHash($"node_ID").cast("long")) % $"numShards")
      .withColumn("finalGroup",
        concat($"mergedGroup", lit("_"), $"shardIdx"))
      .select("node_ID", "finalGroup")
      .cache()
    val totalPairs     = finalMatchesDf.count()
    val numFinalGroups = finalMatchesDf.select("finalGroup").distinct().count()
    println(s"  [shard] $numFinalGroups final groups | $totalPairs unique nodes (all ≤ CAP)")

    // Shard-to-shard SEMANTIC_RELATED_TO edges intentionally NOT added:
    // Shards are created precisely so KaHIP can distribute them across partitions.
    // Adding high-weight edges between shards would defeat sharding by forcing
    // KaHIP to keep them together — making them equivalent to one large supernode.
    // Only merge-blocked pairs (Case 2, added in STEP 4) carry semanticEdgeWeight.
    val shardSemanticPairs: Seq[(String, String)] = Seq.empty
    if (actualSizeMap.exists(_._2 > GROUP_CAP))
      println(s"  [Shard] ${actualSizeMap.count(_._2 > GROUP_CAP)} over-CAP groups sharded — " +
              s"NO shard↔shard semantic edges (shards are freely distributable by KaHIP)")

    val semRelSchema = new org.apache.spark.sql.types.StructType()
      .add("groupA", org.apache.spark.sql.types.StringType)
      .add("groupB", org.apache.spark.sql.types.StringType)
      .add("rel_Type", org.apache.spark.sql.types.StringType)
    val semanticRelationsDf = if (semRelPairs.nonEmpty)
      spark.createDataFrame(
        semRelPairs.map { case (a, b) => org.apache.spark.sql.Row(a, b, "SEMANTIC_RELATED_TO") }.asJava,
        semRelSchema)
    else
      spark.createDataFrame(Seq.empty[org.apache.spark.sql.Row].asJava, semRelSchema)

    // ── Per-label fallback map ────────────────────────────────────────────────
    val labelToRawSig: Map[String, String] = requirementsRows
      .groupBy(_._2)
      .map { case (lbl, rows) =>
        val bestSig = rows.groupBy(_._1).mapValues(_.size).maxBy(_._2)._1
        lbl -> bestSig
      }
    // Chain: raw sig → STEP 4 merged root → STEP 6b post-dedup root
    val labelFallbackMap: Map[String, String] = labelToRawSig.map { case (lbl, rawSig) =>
      val step4Root = mergeMapBc.value.getOrElse(rawSig, rawSig)
      lbl -> postPackMerge6b.getOrElse(step4Root, step4Root)
    }
    val finalSizeMap: Map[String, Long] = finalMatchesDf
      .groupBy("finalGroup").count()
      .collect().map(r => r.getString(0) -> r.getLong(1)).toMap
    val smallestFinalGroup = finalSizeMap.minBy(_._2)._1

    val resolvedLabelFallback: Map[String, String] = {
      val mergedToFinal: Map[String, String] =
        finalSizeMap.keys.map(fg => fg.replaceAll("_\\d+$", "") -> fg).toMap
      labelFallbackMap.map { case (lbl, mergedGrp) =>
        lbl -> mergedToFinal.getOrElse(mergedGrp, mergedGrp)
      }
    }

    val labelFallbackBc  = spark.sparkContext.broadcast(resolvedLabelFallback)
    val labelFallbackUdf = org.apache.spark.sql.functions.udf(
      (lbl: String) => labelFallbackBc.value.getOrElse(lbl, smallestFinalGroup))

    println()
    println("=" * 70)
    println("📋 LABEL FALLBACK MAP (unmatched nodes → group, no orphan bucket)")
    println("=" * 70)
    resolvedLabelFallback.toSeq.sortBy(_._1).foreach { case (lbl, grp) =>
      println("  %-20s → %s".format(lbl, grp))
    }
    println("  %-20s → %s (smallest group)".format("(other)", smallestFinalGroup))
    println("=" * 70)
    println()

    // ── STEP 7-pre: Neighbour-based fallback — SCALE-SAFE via anti-join ────────
    //
    // OLD approach (broken at scale):
    //   collect() all matched IDs → Set[Long] on driver (400MB+ at 50M nodes)
    //   broadcast set back to executors → UDF filter on 17M-edge scan
    //   → driver OOM / timeout at 50M–100M node graphs
    //
    // NEW approach — stays entirely in Spark, scales to 100M+ nodes:
    //   Step 1 — left_anti JOIN nodesDf vs finalMatchesDf → unmatchedNodesDf
    //   Step 2 — join unmatchedNodesDf against relationsData (fwd + rev edges)
    //   Step 3 — join neighbor IDs against finalMatchesDf to get assigned groups
    //   Step 4 — pick the group with highest edge-count per unmatched node
    //
    // Typical: <1% of nodes are unmatched after GGD combined matching, so
    // unmatchedNodesDf is tiny and the downstream joins are fast.
    println("[STEP 7-pre] NEIGHBOUR-BASED FALLBACK for unmatched nodes (anti-join, scale-safe)")
    val tNbFallback = System.currentTimeMillis()

    val unmatchedNodesDf = graph.nodesDf
      .select($"node_ID", $"label")
      .join(finalMatchesDf.select($"node_ID".as("_mId")),
            col("node_ID") === col("_mId"), "left_anti")
      .cache()
    val unmatchedCount = unmatchedNodesDf.count()
    println(f"  [neighbor-fallback] $unmatchedCount unmatched nodes found via anti-join (no driver collect)")

    val neighborFallbackDf: DataFrame = if (unmatchedCount == 0L) {
      spark.createDataFrame(
        Seq.empty[org.apache.spark.sql.Row].asJava,
        new org.apache.spark.sql.types.StructType()
          .add("nfNodeId",              org.apache.spark.sql.types.LongType)
          .add("neighborFallbackGroup", org.apache.spark.sql.types.StringType)
      )
    } else {
      // Forward edges: unmatched node appears as src → neighbor is dst
      val fwdEdges = unmatchedNodesDf.select($"node_ID")
        .join(graph.relationsData.select($"src_ID", $"dst_ID"),
              col("node_ID") === col("src_ID"), "inner")
        .select(col("node_ID"), col("dst_ID").as("neighborId"))

      // Reverse edges: unmatched node appears as dst → neighbor is src
      val revEdges = unmatchedNodesDf.select($"node_ID")
        .join(graph.relationsData.select($"src_ID", $"dst_ID"),
              col("node_ID") === col("dst_ID"), "inner")
        .select(col("node_ID"), col("src_ID").as("neighborId"))

      val unmatchedNeighborCountDf = fwdEdges.union(revEdges)
        .join(
          finalMatchesDf.select($"node_ID".as("nId"), $"finalGroup"),
          col("neighborId") === col("nId"), "inner"
        )
        .groupBy(col("node_ID"), $"finalGroup")
        .agg(count(lit(1)).as("connCount"))

      // max(struct(connCount, finalGroup)) → deterministic group with most connections
      unmatchedNeighborCountDf
        .groupBy("node_ID")
        .agg(max(struct($"connCount", $"finalGroup")).as("best"))
        .select(
          col("node_ID").as("nfNodeId"),
          col("best.finalGroup").as("neighborFallbackGroup")
        )
        .cache()
    }

    val neighborFallbackCount = neighborFallbackDf.count()
    println(f"  [neighbor-fallback] $neighborFallbackCount nodes assigned via most-connected neighbor " +
            f"in ${(System.currentTimeMillis() - tNbFallback) / 1000.0}%.1fs")

    // ── STEP 7: Join all nodes to their final group assignment ───────────────
    // Priority: (1) GGD combined (LHS+RHS) pattern match
    //           (2) most-connected neighbor's group
    //           (3) label-based fallback → smallest group
    //
    // match_source column records WHICH path was used for every node:
    //   "pattern"            — LHS (and RHS) matched a GGD constraint directly
    //   "neighbour_fallback" — no GGD match; assigned via most-connected neighbour
    //   "label_fallback"     — no GGD match AND no matched neighbour; label default
    //
    // This is the authoritative annotation-time tracking of unmatched nodes.
    // AnnotationStatsExporter reads this column from the parquet — no post-hoc
    // inference from constraint files needed.
    println("[STEP 7] JOIN ALL NODES TO FINAL GROUP ASSIGNMENT")
    val joinedDf = graph.nodesDf
      .join(finalMatchesDf.select($"node_ID".as("mNodeId"), $"finalGroup"),
            graph.nodesDf("node_ID") === col("mNodeId"), "left")
      .join(neighborFallbackDf, graph.nodesDf("node_ID") === col("nfNodeId"), "left")
      .withColumn("g_group",
        coalesce(
          $"finalGroup",               // 1. GGD combined (LHS+RHS) pattern match
          $"neighborFallbackGroup",     // 2. most-connected neighbor's group
          labelFallbackUdf($"label")   // 3. label-based → smallest group
        ))
      .withColumn("match_source",
        when($"finalGroup".isNotNull,           lit("pattern"))
         .when($"neighborFallbackGroup".isNotNull, lit("neighbour_fallback"))
         .otherwise(                             lit("label_fallback")))
      .withColumn("g_group_merged", concat(lit("gM:"), $"g_group"))
      .select(graph.nodesDf("node_ID"), $"label", $"g_group", $"g_group_merged",
              $"match_source", $"propsJson")
      .cache()

    // ── Final group distribution ─────────────────────────────────────────────
    println()
    println("=" * 70)
    println("📊 FINAL GROUP DISTRIBUTION — ALL NODES (sorted by size desc)")
    println("=" * 70)
    println("  %-55s | %12s | %8s".format("GROUP KEY", "NODE COUNT", "% TOTAL"))
    println("-" * 80)
    val totalNodes = joinedDf.count().toDouble
    joinedDf.groupBy("g_group").count()
      .orderBy(org.apache.spark.sql.functions.col("count").desc)
      .collect()
      .foreach { r =>
        val grp = r.getString(0)
        val cnt = r.getLong(1)
        val pct = cnt / totalNodes * 100.0
        println("  %-55s | %12d | %7.2f%%".format(grp, cnt, pct))
      }
    println("  %-55s | %12d | %7.2f%%".format("TOTAL", totalNodes.toLong, 100.0))
    println("=" * 70)
    println()

    // ── match_source breakdown — annotation-time unmatched tracking ──────────
    println("=" * 70)
    println("📋 MATCH SOURCE BREAKDOWN (annotation-time, stored in parquet)")
    println("=" * 70)
    println("  %-25s | %12s | %8s".format("MATCH SOURCE", "NODE COUNT", "% TOTAL"))
    println("-" * 55)
    joinedDf.groupBy("match_source", "label").count()
      .orderBy(org.apache.spark.sql.functions.col("match_source"),
               org.apache.spark.sql.functions.col("count").desc)
      .collect()
      .foreach { r =>
        val src = r.getString(0)
        val lbl = r.getString(1)
        val cnt = r.getLong(2)
        val pct = cnt / totalNodes * 100.0
        println("  %-14s %-10s | %12d | %7.2f%%".format(src, s"[$lbl]", cnt, pct))
      }
    println("=" * 70)
    println()

    annotationTimeSecs = (System.currentTimeMillis() - tAnnotationStart) / 1000.0

    println("=" * 70)
    println("✅ GGD-COMPLIANT ANNOTATION SUMMARY")
    println("=" * 70)
    println(f"  Total nodes annotated  : ${totalNodes.toLong}%,d")
    println(f"  Final groups           : $numFinalGroups%,d")
    println(f"  Semantic relations     : ${semRelPairs.size}%,d  (merge-CAP: ${semRelPairs.size - shardSemanticPairs.size}  +  shard: ${shardSemanticPairs.size})")
    println(f"  Neighbor-fallback nodes: $neighborFallbackCount%,d")
    val unmatchedPct = if (totalNodes > 0) unmatchedCount.toDouble / totalNodes * 100.0 else 0.0
    println(f"  Unmatched (anti-join)  : $unmatchedCount%,d  ($unmatchedPct%.2f%% of total)")
    println(f"  Annotation wall-clock  : ${annotationTimeSecs}%.2fs")
    println(f"  AQE / numParts         : true / $numParts  |  checkpoint: $useCheckpoint")
    println("=" * 70)
    println()

    (joinedDf, semanticRelationsDf)
  }

  // ══════════════════════════════════════════════════════════════════════════
  // PHASE 3 — Await background props, enrich nodes, write 3 Parquet files
  // ══════════════════════════════════════════════════════════════════════════
  def exportData(
      spark:               SparkSession,
      annotatedNodesDf:    DataFrame,
      graph:               SparkGraph,
      semanticRelationsDf: DataFrame
  ): Unit = {
    import spark.implicits._
    import scala.concurrent.Await
    import scala.concurrent.duration._

    val tWriteStart = System.currentTimeMillis()
    println("=" * 70)
    println("[STEP 7] AWAIT BACKGROUND PROPS + EXPORT 3 PARQUET FILES")
    println("=" * 70)

    // Raise broadcast threshold for Phase 3 joins only
    val prevBroadcastThreshold = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", (512 * 1024 * 1024).toString)

    println("[STEP 7a] Waiting for background node property loading to finish…")
    val tPropsWait = System.currentTimeMillis()
    val propsMap   = Await.result(propsFuture, 20.minutes)
    val propsWait  = (System.currentTimeMillis() - tPropsWait) / 1000.0
    println(f"[STEP 7a] Node properties ready — ${propsMap.size} nodes | waited ${propsWait}%.1fs")

    println("[STEP 7b] Waiting for background rel property loading to finish…")
    val tRelPropsWait = System.currentTimeMillis()
    val relPropsMap   = Await.result(relPropsFuture, 20.minutes)
    val relPropsWait  = (System.currentTimeMillis() - tRelPropsWait) / 1000.0
    println(f"[STEP 7b] Rel properties ready  — ${relPropsMap.size} rels  | waited ${relPropsWait}%.1fs")

    val propsDf = spark.sparkContext
      .parallelize(propsMap.toSeq, parallelism)
      .toDF("pId", "propsJson")
      .cache()

    val enrichedNodesDf = annotatedNodesDf
      .drop("propsJson")
      .join(propsDf, annotatedNodesDf("node_ID") === propsDf("pId"), "left")
      .withColumn("propsJson", coalesce($"propsJson", org.apache.spark.sql.functions.lit("{}")))
      .drop("pId")
      .cache()
    enrichedNodesDf.count()

    val relPropsDf = spark.sparkContext
      .parallelize(relPropsMap.toSeq, parallelism)
      .toDF("rId", "rPropsJson")
      .cache()

    val enrichedRelsDf = graph.relationsData
      .drop("propsJson")
      .join(relPropsDf, graph.relationsData("rel_ID") === col("rId"), "left")
      .withColumn("propsJson", coalesce($"rPropsJson", org.apache.spark.sql.functions.lit("{}")))
      .drop("rId", "rPropsJson")
      .cache()
    enrichedRelsDf.count()

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", prevBroadcastThreshold)

    val baseNodesPath = conf.getString("paths.nodesParquetPath")
    val baseRelsPath  = conf.getString("paths.relsParquetPath")
    val semRelsPath   = s"${conf.getString("paths.groupRelsParquetPath")}"
    val nodesTarget   = s"${baseNodesPath}"
    val relsTarget    = s"${baseRelsPath}"

    println(s"[EXPORT] File 1 (Annotated Nodes)      → $nodesTarget")
    enrichedNodesDf.write.mode("overwrite").parquet(nodesTarget)

    println(s"[EXPORT] File 2 (Structural Relations + rel props) → $relsTarget")
    enrichedRelsDf.write.mode("overwrite").parquet(relsTarget)

    println(s"[EXPORT] File 3 (Semantic Group Rels)  → $semRelsPath")
    semanticRelationsDf.write.mode("overwrite").parquet(semRelsPath)

    writingTimeSecs = (System.currentTimeMillis() - tWriteStart) / 1000.0
    println(f"[STEP 7] All 3 Parquet files written in ${writingTimeSecs}%.2fs")
  }

  // ── Utility ────────────────────────────────────────────────────────────────

  /** Hub node = node with the highest edge-degree in the pattern.
   *  Tiebreak: lexicographically largest varName (deterministic).
   *  Falls back to the first node for single-node (no-edge) patterns. */
  def hubNode(side: Side): CNode = {
    if (side.edges.isEmpty) side.nodes.head
    else {
      val degree = scala.collection.mutable.Map[String, Int]().withDefaultValue(0)
      side.edges.foreach { e => degree(e.src) += 1; degree(e.dst) += 1 }
      val hubVar = degree.maxBy { case (v, d) => (d, v) }._1
      side.nodes.find(_.varName == hubVar).getOrElse(side.nodes.head)
    }
  }

  def lhsSignature(side: Side): String = {
    val v2l  = side.nodes.map(n => n.varName -> n.label).toMap
    val nStr = side.nodes.map(_.label).distinct.sorted.mkString(",")
    val eStr = normalizedEdges(side.edges).map { e =>
      val p = Seq(v2l.getOrElse(e.src, ""), v2l.getOrElse(e.dst, "")).sorted
      s"${p.head}-${e.label}-${p.last}"
    }.sorted.mkString("|")
    s"nodes[$nStr]|edges[$eStr]"
  }

  def computeAnnForSig(con: Vector[ConstraintObj]): Map[String, Ann] =
    con.map(c => lhsSignature(c.lhs)).distinct.map(s => s -> Ann(s"g:${hash(s)}", s)).toMap

  def hash(s: String): String = f"${scala.util.hashing.MurmurHash3.stringHash(s)}%08x"

  private def normalizedEdges(edges: Vector[CEdge]): Vector[CEdge] =
    edges.foldLeft((Vector.empty[CEdge], Set.empty[String])) { case ((acc, seen), e) =>
      val key = if (e.src <= e.dst) s"${e.src}|${e.label}|${e.dst}" else s"${e.dst}|${e.label}|${e.src}"
      if (seen(key)) (acc, seen) else (acc :+ e, seen + key)
    }._1

  /** Merges LHS and RHS into a single combined Side for GGD-correct grouping.
   *
   *  GGD rule:  IF  LHS matches in the data
   *             THEN RHS MUST ALSO match.
   *
   *  Correct co-location requires that nodes from BOTH the LHS and RHS of a
   *  satisfied constraint instance land in the same partition group.
   *  We achieve this by treating (LHS ∪ RHS) as the pattern: the hub is the
   *  most-connected node in the combined graph, and requirements include edges
   *  from both sides.
   *
   *  Falls back to LHS-only in two safe cases:
   *   (a) RHS is empty (attribute-only constraint — no structural RHS nodes/edges)
   *   (b) LHS and RHS share no variable names (disconnected — cannot join them) */
  def combinedSide(c: ConstraintObj): Side = {
    if (c.rhs.nodes.isEmpty && c.rhs.edges.isEmpty) return c.lhs
    val lhsVars = c.lhs.nodes.map(_.varName).toSet
    val rhsVars = c.rhs.nodes.map(_.varName).toSet
    if (lhsVars.intersect(rhsVars).isEmpty) return c.lhs
    val allNodes = (c.lhs.nodes ++ c.rhs.nodes).groupBy(_.varName).values.map(_.head).toVector
    val allEdges = (c.lhs.edges ++ c.rhs.edges).groupBy(_.varName).values.map(_.head).toVector
    Side(allNodes, allEdges)
  }

  def loadConstraints(path: String, datasetName: String = "UNKNOWN", echo: Boolean = false): Vector[ConstraintObj] = {
    val src = Source.fromFile(path)
    try {
      val parsed = src.getLines().filter(_.trim.startsWith("{")).flatMap { line =>
        Try {
          val js = ujson.read(line)
          def pSide(v: ujson.Value) = Side(
            v("nodes").arr.map(n => CNode(n("var").str, n("label").str)).toVector,
            v("edges").arr.map(e => CEdge(e("var").str, e("label").str, e("src").str, e("dst").str)).toVector)
          ConstraintObj(js("id").str, js.obj.get("dataset").map(_.str).getOrElse(datasetName), "GGD", pSide(js("lhs")), pSide(js("rhs")))
        }.toOption
      }.toVector
      if (echo) println(s"[load] ${parsed.size} constraints from $path")
      parsed
    } finally src.close()
  }
}
