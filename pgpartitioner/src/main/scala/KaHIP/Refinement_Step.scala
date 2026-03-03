package pgpartitioner

import org.apache.spark.sql.{DataFrame, SparkSession, Column}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.storage.StorageLevel

object RefinementSpark {

  final case class Config(
    k: Int,
    maxIters: Int = 1,                 // this implementation is ONE-PASS (kept for future)
    maxMovesPerIter: Int = 200,        // global cap of accepted moves
    minGain: Long = 5L,
    imbalance: Double = 1.02,          // e.g., 1.02 => 2% imbalance
    shuffleParts: Int = 64,
    broadcastNodeToGroup: Boolean = false, // IMPORTANT: usually false for large graphs
    boundaryOnly: Boolean = true,      // only refine boundary groups (big speed win)
    perTargetPreLimitFactor: Int = 5,  // keep top (maxMovesPerIter * factor) per target before cumSum window
    debug: Boolean = false
  )

  /**
    * Fast, semantic-safe refinement:
    * - move unit = g_group_merged (atomic): never splits groups
    * - precomputes group graph ONCE
    * - considers moves only for BOUNDARY groups (optional, default true)
    * - picks best move per group using groupBy + max(struct(...)) (NO per-group window)
    * - capacity selection: per-target pre-limit + cumulative moved size window (much smaller input)
    *
    * nodesDF must contain: nodeIdCol, groupCol, partCol
    * relsDF must contain: srcCol, dstCol, (optional) weightColOpt
    */
  def refineByGroups(
      spark: SparkSession,
      nodesDF: DataFrame,
      relsDF: DataFrame,
      cfg: Config,
      nodeIdCol: String = "node_ID",
      groupCol: String = "g_group_merged",
      partCol: String = "partition",
      srcCol: String = "src_ID",
      dstCol: String = "dst_ID",
      weightColOpt: Option[String] = None
  ): DataFrame = {

    import spark.implicits._

    // Sensible defaults for performance
    spark.conf.set("spark.sql.shuffle.partitions", cfg.shuffleParts.toString)
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

    // -----------------------------
    // 0) Choose edge weight column
    // -----------------------------
    val weightCol: Column =
      weightColOpt
        .filter(relsDF.columns.contains)
        .map(c => col(c).cast("long"))
        .getOrElse(lit(1L))

    // -----------------------------
    // 1) node -> group (cached)
    // -----------------------------
    val nodeToGroup = nodesDF
      .select(col(nodeIdCol).cast("long").as("nid"), col(groupCol).cast("string").as("gid"))
      .dropDuplicates("nid")
      .repartition($"nid")
      .persist(StorageLevel.MEMORY_AND_DISK)

    // -----------------------------
    // 2) group sizes (cached)
    // -----------------------------
    val groupSize = nodesDF
      .select(col(groupCol).cast("string").as("gid"))
      .groupBy("gid")
      .agg(count(lit(1)).cast("long").as("gSize"))
      .persist(StorageLevel.MEMORY_AND_DISK)

    val totalNodes: Long =
      groupSize.agg(sum(col("gSize")).as("total")).first().getAs[Long]("total")

    val ideal: Long      = math.ceil(totalNodes.toDouble / cfg.k).toLong
    val capPerPart: Long = math.ceil(ideal * cfg.imbalance).toLong

    println(s"[REFINE] totalNodes=$totalNodes idealPerPart=$ideal capPerPart=$capPerPart")

    // -----------------------------
    // 3) group -> current partition (cached)
    // -----------------------------
    // If your pipeline is semantic-safe, each gid should already map to exactly one partition.
    val groupPart0 = nodesDF
      .select(col(groupCol).cast("string").as("gid"), col(partCol).cast("int").as("part"))
      .groupBy($"gid")
      .agg(max($"part").as("part"))
      .repartition($"gid")
      .persist(StorageLevel.MEMORY_AND_DISK)

    if (cfg.debug) {
      val multiPart = nodesDF
        .select(col(groupCol).cast("string").as("gid"), col(partCol).cast("int").as("part"))
        .distinct()
        .groupBy("gid")
        .agg(count(lit(1)).as("nParts"))
        .filter($"nParts" > 1)
        .limit(20)

      if (!multiPart.rdd.isEmpty()) {
        println("[REFINE][WARN] Some groups appear in multiple partitions in input nodesDF (showing up to 20):")
        multiPart.show(false)
      }
    }

    // ------------------------------------------------
    // 4) PRECOMPUTE GROUP GRAPH ONCE (gid-gid weighted)
    // ------------------------------------------------
    val edges0 = relsDF
      .select(
        col(srcCol).cast("long").as("src"),
        col(dstCol).cast("long").as("dst"),
        weightCol.as("w")
      )
      .filter($"src".isNotNull && $"dst".isNotNull)

    val ntgSrc = nodeToGroup.withColumnRenamed("nid", "src").withColumnRenamed("gid", "g1")
    val ntgDst = nodeToGroup.withColumnRenamed("nid", "dst").withColumnRenamed("gid", "g2")

    val joined =
      if (cfg.broadcastNodeToGroup) {
        // Only safe if nodeToGroup is truly small (usually it isn't)
        edges0.join(broadcast(ntgSrc), Seq("src")).join(broadcast(ntgDst), Seq("dst"))
      } else {
        // Shuffle join path (recommended for large graphs)
        edges0
          .repartition($"src")
          .join(ntgSrc.repartition($"src"), Seq("src"))
          .repartition($"dst")
          .join(ntgDst.repartition($"dst"), Seq("dst"))
      }

    // Build undirected group edges (ga < gb), summed weight
    val baseEdges = joined
      .select($"g1", $"g2", $"w")
      .filter($"g1".isNotNull && $"g2".isNotNull && $"g1" =!= $"g2")
      .select(
        when($"g1" < $"g2", $"g1").otherwise($"g2").as("ga"),
        when($"g1" < $"g2", $"g2").otherwise($"g1").as("gb"),
        $"w"
      )
      .groupBy($"ga", $"gb")
      .agg(sum($"w").cast("long").as("w"))

    // Directed view for joins with neighbor partitions
    val groupEdgesDir = baseEdges
      .select(col("ga").as("g"), col("gb").as("ng"), col("w"))
      .union(baseEdges.select(col("gb").as("g"), col("ga").as("ng"), col("w")))
      .repartition($"g")
      .persist(StorageLevel.MEMORY_AND_DISK)

    // -----------------------------
    // Helpers
    // -----------------------------
    def computeLoadsDF(gp: DataFrame): DataFrame = {
      gp.join(groupSize, Seq("gid"), "left")
        .na.fill(0L, Seq("gSize"))
        .groupBy(col("part").as("p"))
        .agg(sum(col("gSize")).cast("long").as("load"))
    }

    /** boundary groups = groups with at least one neighbor in a different partition */
    def boundaryGroups(gp: DataFrame): DataFrame = {
      val gCur = gp.select($"gid".as("g"), $"part".as("curPart"))
      val nCur = gp.select($"gid".as("ng"), $"part".as("nPart"))

      groupEdgesDir
        .join(gCur, Seq("g"))
        .join(nCur, Seq("ng"))
        .filter($"curPart" =!= $"nPart")
        .select($"g".as("gid"))
        .distinct()
    }

    /**
      * Compute candidate best move per group:
      * gain(g -> p2) = wTo(p2) - wTo(curPart)
      *
      * Fast: choose best per group with groupBy + max(struct(...)) (NO per-group window).
      */
    def computeBestMovePerGroup(gp: DataFrame): DataFrame = {
      val gCur = gp.select($"gid".as("g"), $"part".as("curPart"))
      val nCur = gp.select($"gid".as("ng"), $"part".as("nPart"))

      val gWithNeighborPart =
        groupEdgesDir
          .join(gCur, Seq("g"))
          .join(nCur, Seq("ng"))
          .select($"g", $"curPart", $"nPart", $"w")

      val wToPart =
        gWithNeighborPart
          .groupBy($"g", $"curPart", $"nPart")
          .agg(sum($"w").cast("long").as("wTo"))

      val wToCur =
        wToPart
          .filter($"nPart" === $"curPart")
          .select($"g", $"wTo".as("wToCur"))

      val cand =
        wToPart
          .filter($"nPart" =!= $"curPart")
          .join(wToCur, Seq("g"), "left")
          .na.fill(0L, Seq("wToCur"))
          .withColumn("gain", ($"wTo" - $"wToCur").cast("long"))
          .filter($"gain" >= lit(cfg.minGain))

      // Best move per group: prioritize higher gain, then higher wTo, then stable tie-break on nPart
      val best =
        cand
          .groupBy($"g", $"curPart")
          .agg(max(struct($"gain", $"wTo", $"nPart")).as("best"))
          .select(
            $"g".as("gid"),
            $"curPart".as("fromPart"),
            $"best.nPart".as("toPart"),
            $"best.gain".as("gain")
          )

      best
    }

    /**
      * Capacity-safe selection WITHOUT collect:
      * - compute current loads per partition
      * - remaining(toPart) = cap - load(toPart)
      * - pre-limit per toPart (top gains only) to reduce window work
      * - accept while cumulative moved size <= remaining
      * - apply a global maxMovesPerIter too
      */
    def selectMovesWithCapacity(bestMoves: DataFrame, gp: DataFrame): DataFrame = {
      val loads = computeLoadsDF(gp)
        .withColumn("remaining", (lit(capPerPart) - col("load")).cast("long"))
        .select($"p", $"remaining")

      // attach gSize + remaining capacity of toPart
      val m0 = bestMoves
        .join(groupSize, Seq("gid"), "left")
        .na.fill(0L, Seq("gSize"))
        .join(broadcast(loads), bestMoves("toPart") === loads("p"), "left")
        .na.fill(0L, Seq("remaining"))
        .drop("p")

      // keep only moves that individually fit
      val m1 = m0.filter($"gSize" <= $"remaining")

      // Pre-limit per toPart BEFORE cumulative sum to avoid skew-heavy windows
      val winPre = Window.partitionBy($"toPart").orderBy($"gain".desc, $"gid".asc)
      val preLimitN = math.max(cfg.maxMovesPerIter * cfg.perTargetPreLimitFactor, cfg.maxMovesPerIter)

      val mTop = m1
        .withColumn("rn", row_number().over(winPre))
        .filter($"rn" <= lit(preLimitN))
        .drop("rn")

      // cumulative moved size within each target partition
      val winTo = Window.partitionBy($"toPart").orderBy($"gain".desc, $"gid".asc)
      val picked = mTop
        .withColumn("cumMoved", sum($"gSize").over(winTo))
        .filter($"cumMoved" <= $"remaining")
        .orderBy($"gain".desc)
        .limit(cfg.maxMovesPerIter)
        .select($"gid", $"toPart")

      picked
    }

    // -------------------------
    // 5) ONE-PASS REFINE (FAST + CAPACITY SAFE)
    // -------------------------
    val groupPart = groupPart0

    val bestAll = computeBestMovePerGroup(groupPart)

    // Only boundary groups => big speedup
    val best1 =
      if (cfg.boundaryOnly) {
        val bnd = boundaryGroups(groupPart).persist(StorageLevel.MEMORY_AND_DISK)
        val out = bestAll.join(bnd, Seq("gid"), "inner")
        bnd.unpersist()
        out
      } else bestAll

    val moves1 = selectMovesWithCapacity(best1, groupPart)

    // Apply moves
    val updatedGroupPart = groupPart
      .join(moves1, Seq("gid"), "left")
      .withColumn("part", coalesce(col("toPart"), col("part")))
      .drop("toPart")
      .repartition($"gid")
      .persist(StorageLevel.MEMORY_AND_DISK)

    // -------------------------
    // 6) Return refined nodes (node partitions updated via gid -> part)
    // -------------------------
    val refinedNodes = nodesDF
      .drop(partCol)
      .join(updatedGroupPart.select($"gid", $"part"), nodesDF(groupCol) === updatedGroupPart("gid"), "left")
      .drop(updatedGroupPart("gid"))
      .withColumnRenamed("part", partCol)

    // cleanup
    nodeToGroup.unpersist()
    groupSize.unpersist()
    groupEdgesDir.unpersist()
    groupPart0.unpersist()
    updatedGroupPart.unpersist()

    refinedNodes
  }
}