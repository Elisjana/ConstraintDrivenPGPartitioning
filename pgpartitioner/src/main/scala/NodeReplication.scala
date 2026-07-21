package pgpartitioner

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.broadcast.Broadcast



object NodeReplication {

  case class ReplicationResult(nodeAssignments: DataFrame, ghostEdges: DataFrame)

  private case class GNode(v: String, label: String)
  private case class GEdge(v: String, label: String, src: String, dst: String)
  private case class GGD(id: String, lhsNodes: Seq[GNode], lhsEdges: Seq[GEdge], rhsNodes: Seq[GNode], rhsEdges: Seq[GEdge])

  
  private val ggdNodeSchema = StructType(Seq(
        StructField("var", StringType, nullable = true),
        StructField("label", StringType, nullable = true)
    )
  )

  private val ggdEdgeSchema = StructType(Seq(
        StructField("var", StringType, nullable = true),
        StructField("label", StringType, nullable = true),
        StructField("src", StringType, nullable = true),
        StructField("dst", StringType, nullable = true)
    )
  )

  private val ggdSideSchema = StructType(Seq(
        StructField("nodes", ArrayType(ggdNodeSchema), nullable = true),
        StructField("edges", ArrayType(ggdEdgeSchema), nullable = true)
    )
  )

  private val ggdFileSchema = StructType(Seq(
        StructField("id", StringType, nullable = true),
        StructField("lhs", ggdSideSchema, nullable = true),
        StructField("rhs", ggdSideSchema, nullable = true)
    )
  )

  private def loadGGDs(spark: SparkSession, constraintsPath: String): Seq[GGD] = {
    import spark.implicits._
    val df = spark.read.schema(ggdFileSchema).json(constraintsPath)

    def nodesOf(side: String): Map[String, Seq[GNode]] =
        df.select(col("id").as("ggd"), explode(col(s"$side.nodes")).as("n"))
            .select(col("ggd"), col("n.var").as("v"), col("n.label").as("label"))
            .collect()
            .map(r => (r.getString(0), GNode(r.getString(1), r.getString(2))))
            .groupBy(_._1).mapValues(_.map(_._2).toSeq).toMap



    def edgesOf(side: String): Map[String, Seq[GEdge]] =
        df.select(col("id").as("ggd"), explode(col(s"$side.edges")).as("e"))
            .select(col("ggd"), col("e.var").as("v"), col("e.label").as("label"),
                    col("e.src").as("src"), col("e.dst").as("dst"))
            .collect()
            .map(r => (r.getString(0), GEdge(r.getString(1), r.getString(2), r.getString(3), r.getString(4))))
            .groupBy(_._1).mapValues(_.map(_._2).toSeq).toMap



    val lhsN = nodesOf("lhs"); val lhsE = edgesOf("lhs")
    val rhsN = nodesOf("rhs"); val rhsE = edgesOf("rhs")
    val ids  = df.select("id").as[String].collect().distinct.toSeq

    ids.map(id => GGD(id,
        lhsN.getOrElse(id, Seq.empty), lhsE.getOrElse(id, Seq.empty),
        rhsN.getOrElse(id, Seq.empty), rhsE.getOrElse(id, Seq.empty)))
  }


  private final class PatternTooLargeException(msg: String) extends RuntimeException(msg)

  private def resolvePattern(
        edgesByType: Map[String, DataFrame],
        patternEdges: Seq[GEdge],
        seed: DataFrame,
        maxIntermediateRows: Long = 50000000L

  ): DataFrame = {

      def checked(df: DataFrame, step: String): DataFrame = {
            val c = df.count()
            if (c > maxIntermediateRows)
                  throw new PatternTooLargeException(
                        s"intermediate join after '$step' reached $c%,d rows, exceeding the $maxIntermediateRows%,d cap " +
                        "(likely a node with high fan-out on more than one of the pattern's edge types)")
            df
      }

      var bound   = seed
      var pending = patternEdges

      if (bound.columns.isEmpty && pending.nonEmpty) {
          val e0 = pending.head
          val sc = s"${e0.src}_id"; val dc = s"${e0.dst}_id"
          bound = checked(edgesByType(e0.label).select(col("src_ID").as(sc), col("dst_ID").as(dc)).distinct(), s"bootstrap ${e0.label}")
          pending = pending.tail
      }

        var progress = true
        while (pending.nonEmpty && progress) {
              progress = false
              val boundCols = bound.columns.toSet

              val extendable = pending.find { e =>
                    boundCols.contains(s"${e.src}_id") != boundCols.contains(s"${e.dst}_id")
              }

        extendable match {
              case Some(e) =>
                  val sc = s"${e.src}_id"; val dc = s"${e.dst}_id"
                  val typeDf = broadcast(edgesByType(e.label))

                  bound = checked(
                    if (boundCols.contains(sc))
                      bound.join(typeDf.select(col("src_ID").as(sc), col("dst_ID").as(dc)), Seq(sc), "inner")
                    else
                      bound.join(typeDf.select(col("src_ID").as(sc), col("dst_ID").as(dc)), Seq(dc), "inner"),
                    s"extend via ${e.label}"
                  )

                  pending = pending.filterNot(_ == e)

                  progress = true

              case None =>
                  pending.find { e =>
                      boundCols.contains(s"${e.src}_id") && boundCols.contains(s"${e.dst}_id")
                  } foreach { e =>
                    val sc = s"${e.src}_id"; val dc = s"${e.dst}_id"
                    bound = checked(
                      bound.join(broadcast(edgesByType(e.label)).select(col("src_ID").as(sc), col("dst_ID").as(dc)), Seq(sc, dc), "inner"),
                      s"close cycle via ${e.label}"
                    )
                    pending = pending.filterNot(_ == e)

                    progress = true
                  }
            }
        }

        if (pending.nonEmpty)
              println(s"[REPL]   WARNING: ${pending.size} pattern edge(s) disconnected from seed — skipped")
        bound
  }

  def expand(
        refinedNodesDF:   DataFrame,
        relsOrigDF:       DataFrame,
        constraintsPath:  String,
        maxGhostFraction: Double = 0.5

  ): ReplicationResult = {
      val spark = refinedNodesDF.sparkSession
      import spark.implicits._
      spark.conf.set("spark.sql.shuffle.partitions", "400")



    val baseParts = refinedNodesDF
        .select(col("node_ID").cast("long").as("node_ID"), col("partition").cast("int").as("partition"))
        .dropDuplicates("node_ID")
        .localCheckpoint()

    val totalNodes = baseParts.count()

    val partMap: Broadcast[scala.collection.Map[Long, Int]] =
        spark.sparkContext.broadcast(
            baseParts.as[(Long, Int)].collect().toMap
        )

    val lookupPart = udf((id: Long) => partMap.value.getOrElse(id, -1))

    val ggds = loadGGDs(spark, constraintsPath)
    println(s"[REPL] Loaded ${ggds.size} GGDs — LHS-completion, path-scoped replication")

    val relTypeCol =
        if (relsOrigDF.columns.contains("rel_Type")) 
          "rel_Type"

        else if (relsOrigDF.columns.contains("label")) 
          "label"

        else 
          throw new RuntimeException(s"Cannot find edge type column. Available: ${relsOrigDF.columns.mkString(", ")}")

  
    val allEdgeTypes = (ggds.flatMap(_.lhsEdges.map(_.label)) ++ ggds.flatMap(_.rhsEdges.map(_.label))).distinct
    val edgesByType: Map[String, DataFrame] = allEdgeTypes.map { t =>
          t -> relsOrigDF
            .select(col("src_ID").cast("long").as("src_ID"), col("dst_ID").cast("long").as("dst_ID"), col(relTypeCol).as("_rel"))
            .filter(col("_rel") === t)
            .select("src_ID", "dst_ID").distinct()
            .localCheckpoint()
    }.toMap

    val cutCountByType: Map[String, Long] = edgesByType.map { case (t, df) =>
        val cut = df
            .withColumn("srcPart", lookupPart(col("src_ID")))
            .withColumn("dstPart", lookupPart(col("dst_ID")))
            .filter(col("srcPart") =!= col("dstPart"))
            .count()
        t -> cut
    }

    val perGgd: Seq[(DataFrame, DataFrame)] = ggds.flatMap { g =>
        val allEdges         = g.lhsEdges ++ g.rhsEdges
        val lhsVars          = g.lhsNodes.map(_.v).distinct
        val rhsOnlyVars      = g.rhsNodes.map(_.v).distinct.filterNot(lhsVars.contains)
        val relevantTypes    = allEdges.map(_.label).distinct
        val anyCut           = relevantTypes.exists(t => cutCountByType.getOrElse(t, 0L) > 0L)

      if (allEdges.isEmpty) {
          None

      } else if (relevantTypes.nonEmpty && !anyCut) {
          println(s"[REPL] ${g.id}: 0 cut edges among LHS+RHS edge types — pattern always fully co-located, skipped")
          None

      } else {
        val boundAll           = resolvePattern(edgesByType, allEdges, spark.emptyDataFrame)
        val lhsVarsPresent     = lhsVars.filter(v => boundAll.columns.contains(s"${v}_id"))
        val rhsOnlyVarsPresent = rhsOnlyVars.filter(v => boundAll.columns.contains(s"${v}_id"))
        val presentVars        = lhsVarsPresent ++ rhsOnlyVarsPresent

   
        if (lhsVarsPresent.isEmpty) {
          None

        } else {
          val bound = boundAll.select(presentVars.map(v => col(s"${v}_id")): _*).distinct()
          val withParts = presentVars.foldLeft(bound) { (acc, v) => acc.withColumn(s"${v}_part", lookupPart(col(s"${v}_id")))}.distinct()

          val lhsTargetPartsCol  = array_distinct(array(lhsVarsPresent.map(v => col(s"${v}_part")): _*))
          val allTouchedPartsCol = array_distinct(array(presentVars.map(v => col(s"${v}_part")): _*))

          val spreadInstances = withParts
              .withColumn("lhsTargetParts", lhsTargetPartsCol)
              .withColumn("allTouchedParts", allTouchedPartsCol)
              .filter(size(array_except(col("allTouchedParts"), col("lhsTargetParts"))) > 0 || size(col("lhsTargetParts")) > 1)
              .localCheckpoint()

          val spreadCount = spreadInstances.count()
          if (spreadCount == 0) {
              println(s"[REPL] ${g.id}: 0 instances need replication — skipped")
              spreadInstances.unpersist()
              None

          } else {

            val instanceTargets = spreadInstances.withColumn("targetPartition", explode(col("lhsTargetParts")))
            val ghostNodes = presentVars
                  .map(v => instanceTargets
                      .select(col(s"${v}_id").as("node_ID"), col(s"${v}_part").as("nodePartition"), col("targetPartition"))
                      .filter(col("nodePartition") =!= col("targetPartition"))
                      .select(col("node_ID"), col("targetPartition").as("partition")))

                  .reduce(_.union(_)).distinct()
                  .localCheckpoint()

            val n = ghostNodes.count()
            val projectedFraction = if (totalNodes > 0) n.toDouble / totalNodes else 0.0

            spreadInstances.unpersist()

            if (n == 0) {
                ghostNodes.unpersist()
                None

            } else if (maxGhostFraction > 0 && projectedFraction > maxGhostFraction) {
                println(f"[REPL] ${g.id}: SKIPPED — this constraint alone would need $n%,d ghost nodes " +
                      f"(${projectedFraction * 100}%.1f%% of the graph), exceeding maxGhostFraction=${maxGhostFraction * 100}%.0f%%")
                ghostNodes.unpersist()
                None

            } else {
              val edgeInstances = allEdges.flatMap { e =>
                val sc = s"${e.src}_id"; val dc = s"${e.dst}_id"

                if (instanceTargets.columns.contains(sc) && instanceTargets.columns.contains(dc))
                    Some(instanceTargets.select(
                        col(sc).as("src_ID"),
                        col(dc).as("dst_ID"),
                        col("targetPartition").as("partition"),
                        lit(e.label).as("label")
                    ))

                else
                  None
              }

              println(f"[REPL] ${g.id}: $spreadCount instance(s) needed replication -> $n%,d ghost replicas " +
                    f"(${projectedFraction * 100}%.1f%% of graph, into LHS-anchor partitions only)")

              if (edgeInstances.isEmpty) {
                  ghostNodes.unpersist()
                  None

              } else {
                  val ghostEdges = edgeInstances.reduce(_.union(_)).distinct().localCheckpoint()
                  Some((ghostNodes, ghostEdges))
              }
            }
          }
        }
      }
    }

    if (perGgd.isEmpty) {
          println("[REPL] No ghost replicas needed across any GGD")
          partMap.destroy()
          val emptyEdges = relsOrigDF.sparkSession.createDataFrame(
            relsOrigDF.sparkSession.sparkContext.emptyRDD[org.apache.spark.sql.Row],
            
            org.apache.spark.sql.types.StructType(Seq(
                  org.apache.spark.sql.types.StructField("src_ID", org.apache.spark.sql.types.LongType),
                  org.apache.spark.sql.types.StructField("dst_ID", org.apache.spark.sql.types.LongType),
                  org.apache.spark.sql.types.StructField("partition", org.apache.spark.sql.types.IntegerType),
                  org.apache.spark.sql.types.StructField("label", org.apache.spark.sql.types.StringType)
            ))
          )
          return ReplicationResult(baseParts.withColumn("is_ghost", lit(false)), emptyEdges)
    }

    val (ghostNodeFrames, ghostEdgeFrames) = perGgd.unzip

    val allGhostNodes = ghostNodeFrames.reduce(_.union(_)).distinct()
          .join(broadcast(baseParts), Seq("node_ID", "partition"), "left_anti") // never duplicate a real assignment
          .withColumn("is_ghost", lit(true))
          .localCheckpoint()

    val allGhostEdges = ghostEdgeFrames.reduce(_.union(_)).distinct().localCheckpoint()

    val ghostCount = allGhostNodes.count()
    val ghostEdgeCount = allGhostEdges.count()
    val pct = ghostCount.toDouble / totalNodes * 100
    println(f"[REPL] Total: $ghostCount%,d ghost node replicas, $ghostEdgeCount%,d ghost path edges over $totalNodes%,d original nodes ($pct%.1f%% node overhead)")
    
    
    if (maxGhostFraction > 0 && pct / 100.0 > maxGhostFraction)
          println(f"[REPL] WARNING: ghost overhead $pct%.1f%% exceeds maxGhostFraction=${maxGhostFraction * 100}%.0f%% — review constraint patterns")
    
    partMap.destroy()

    
    
    val nodeAssignments = baseParts.withColumn("is_ghost", lit(false)).union(allGhostNodes)
    val totalAssignmentRows  = nodeAssignments.count()
    val distinctAssignmentRows = nodeAssignments.select("node_ID", "partition").distinct().count()
    
    println(s"[REPL] nodeAssignments rows=$totalAssignmentRows  distinct(node_ID,partition)=$distinctAssignmentRows")
    require(
          totalAssignmentRows == distinctAssignmentRows,
          s"[REPL] FATAL: nodeAssignments has ${totalAssignmentRows - distinctAssignmentRows} duplicate (node_ID, partition) row(s)."
    )

    val totalGhostEdgeRows    = allGhostEdges.count()
    val distinctGhostEdgeRows = allGhostEdges.distinct().count()
    
    println(s"[REPL] ghostEdges rows=$totalGhostEdgeRows  distinct=$distinctGhostEdgeRows")
    require(
          totalGhostEdgeRows == distinctGhostEdgeRows,
          s"[REPL] FATAL: ghostEdges has ${totalGhostEdgeRows - distinctGhostEdgeRows} duplicate edge row(s)."
    )


    val perPartitionCounts = nodeAssignments.groupBy("partition").count().collect().map(r => (r.getInt(0), r.getLong(1))).sortBy(_._1)
    println(s"[REPL] Per-partition node totals (native + ghost), each must be <= $totalNodes original nodes:")
    
    perPartitionCounts.foreach { case (p, c) =>
          val flag = if (c > totalNodes) "  <<< EXCEEDS TOTAL NODES — BUG" else ""
          println(f"[REPL]   partition $p%3d: $c%,d nodes$flag")
    }
    require(
      perPartitionCounts.forall(_._2 <= totalNodes),
        s"[REPL] FATAL: a partition's node count exceeds totalNodes ($totalNodes) — " +
          "replication produced duplicate (node_ID, partition) assignments, which should be impossible by construction."
    )

    ReplicationResult(nodeAssignments, allGhostEdges)
  }
}
