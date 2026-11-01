package partitioningModule

import org.apache.spark.sql.{DataFrame, SparkSession, Column}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.storage.StorageLevel



object RefinementSpark {

      final case class Config(
            k: Int,
            maxIters: Int = 1,
            maxMovesPerIter: Int = 200,
            minGain: Long = 5L,
            imbalance: Double = 1.02,
            shuffleParts: Int = 64,
            broadcastNodeToGroup: Boolean = false,
            boundaryOnly: Boolean = true,
            perTargetPreLimitFactor: Int = 5,
            debug: Boolean = false
      )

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
            weightColOpt: Option[String] = None,
            pinnedEdgesDF: Option[DataFrame] = None,
            groupWeightDF: Option[DataFrame] = None

      ): DataFrame = {

            import spark.implicits._
            spark.conf.set("spark.sql.shuffle.partitions", cfg.shuffleParts.toString)
            spark.conf.set("spark.sql.adaptive.enabled", "true")
            spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")


      val weightCol: Column = weightColOpt
            .filter(relsDF.columns.contains)
            .map(c => col(c).cast("long"))
            .getOrElse(lit(1L))


      val nodeToGroup = nodesDF
            .select(col(nodeIdCol).cast("long").as("nid"), col(groupCol).cast("string").as("gid"))
            .dropDuplicates("nid")
            .repartition($"nid")
            .persist(StorageLevel.MEMORY_AND_DISK)


      val groupSize = groupWeightDF match {
            case Some(gw) =>
                  gw.select(col("gid").cast("string").as("gid"), col("gWeight").cast("long").as("gSize"))
                        .persist(StorageLevel.MEMORY_AND_DISK)
            case None =>
                  nodesDF
                        .select(col(groupCol).cast("string").as("gid"))
                        .groupBy("gid")
                        .agg(count(lit(1)).cast("long").as("gSize"))
                        .persist(StorageLevel.MEMORY_AND_DISK)
      }


      val totalNodes: Long = groupSize.agg(sum(col("gSize")).as("total")).first().getAs[Long]("total")
      val ideal: Long      = math.ceil(totalNodes.toDouble / cfg.k).toLong
      val capPerPart: Long = math.ceil(ideal * cfg.imbalance).toLong

      println(s"[REFINE] totalNodes=$totalNodes idealPerPart=$ideal capPerPart=$capPerPart")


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
                  edges0.join(broadcast(ntgSrc), Seq("src")).join(broadcast(ntgDst), Seq("dst"))
            } else {
                  edges0.repartition($"src")
                        .join(ntgSrc.repartition($"src"), Seq("src"))
                        .repartition($"dst")
                        .join(ntgDst.repartition($"dst"), Seq("dst"))
            }

      val structuralPairs = joined
            .select($"g1", $"g2", $"w")
            .filter($"g1".isNotNull && $"g2".isNotNull && $"g1" =!= $"g2")
            .select(
                  when($"g1" < $"g2", $"g1").otherwise($"g2").as("ga"),
                  when($"g1" < $"g2", $"g2").otherwise($"g1").as("gb"),
                  $"w"
            )

      val pinnedPairs = pinnedEdgesDF match {
            case Some(p) =>
                  p.select(col("gid").cast("string").as("g1"), col("ng").cast("string").as("g2"), col("w").cast("long").as("w"))
                        .filter($"g1".isNotNull && $"g2".isNotNull && $"g1" =!= $"g2")
                        .select(
                              when($"g1" < $"g2", $"g1").otherwise($"g2").as("ga"),
                              when($"g1" < $"g2", $"g2").otherwise($"g1").as("gb"),
                              $"w"
                        )
            case None =>
                  structuralPairs.filter(lit(false))
      }

      val baseEdges = structuralPairs.union(pinnedPairs)
            .groupBy($"ga", $"gb")
            .agg(sum($"w").cast("long").as("w"))


      val groupEdgesDir = baseEdges
            .select(col("ga").as("g"), col("gb").as("ng"), col("w"))
            .union(baseEdges.select(col("gb").as("g"), col("ga").as("ng"), col("w")))
            .repartition($"g")
            .persist(StorageLevel.MEMORY_AND_DISK)



      def computeLoadsDF(gp: DataFrame): DataFrame = {
            gp.join(groupSize, Seq("gid"), "left")
                  .na.fill(0L, Seq("gSize"))
                  .groupBy(col("part").as("p"))
                  .agg(sum(col("gSize")).cast("long").as("load"))
      }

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


      def computeBestMovePerGroup(gp: DataFrame): DataFrame = {
            val gCur = gp.select($"gid".as("g"), $"part".as("curPart"))
            val nCur = gp.select($"gid".as("ng"), $"part".as("nPart"))

            val gWithNeighborPart = groupEdgesDir
                  .join(gCur, Seq("g"))
                  .join(nCur, Seq("ng"))
                  .select($"g", $"curPart", $"nPart", $"w")

            val wToPart = gWithNeighborPart
                  .groupBy($"g", $"curPart", $"nPart")
                  .agg(sum($"w").cast("long").as("wTo"))

            val wToCur = wToPart
                  .filter($"nPart" === $"curPart")
                  .select($"g", $"wTo".as("wToCur"))

            val cand = wToPart
                  .filter($"nPart" =!= $"curPart")
                  .join(wToCur, Seq("g"), "left")
                  .na.fill(0L, Seq("wToCur"))
                  .withColumn("gain", ($"wTo" - $"wToCur").cast("long"))
                  .filter($"gain" >= lit(cfg.minGain))

            val best =cand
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


      def selectMovesWithCapacity(bestMoves: DataFrame, gp: DataFrame): DataFrame = {
            val loads = computeLoadsDF(gp)
                  .withColumn("remaining", (lit(capPerPart) - col("load")).cast("long"))
                  .select($"p", $"remaining")

            val m0 = bestMoves
                  .join(groupSize, Seq("gid"), "left")
                  .na.fill(0L, Seq("gSize"))
                  .join(broadcast(loads), bestMoves("toPart") === loads("p"), "left")
                  .na.fill(0L, Seq("remaining"))
                  .drop("p")

            val m1 = m0.filter($"gSize" <= $"remaining")

            val winPre = Window.partitionBy($"toPart").orderBy($"gain".desc, $"gid".asc)
            val preLimitN = math.max(cfg.maxMovesPerIter * cfg.perTargetPreLimitFactor, cfg.maxMovesPerIter)

            val mTop = m1
                  .withColumn("rn", row_number().over(winPre))
                  .filter($"rn" <= lit(preLimitN))
                  .drop("rn")

            val winTo = Window.partitionBy($"toPart").orderBy($"gain".desc, $"gid".asc)
            val picked = mTop
                  .withColumn("cumMoved", sum($"gSize").over(winTo))
                  .filter($"cumMoved" <= $"remaining")
                  .orderBy($"gain".desc)
                  .limit(cfg.maxMovesPerIter)
                  .select($"gid", $"toPart")

            picked
      }

      
      var groupPart  = groupPart0
      var iter       = 0
      var keepGoing  = true

      while (iter < cfg.maxIters && keepGoing) {
            val bestAll = computeBestMovePerGroup(groupPart)
            val best1 =
                  if (cfg.boundaryOnly) {
                        val bnd = boundaryGroups(groupPart).persist(StorageLevel.MEMORY_AND_DISK)
                        val out = bestAll.join(bnd, Seq("gid"), "inner")
                        bnd.unpersist()
                        out
                  } else
                        bestAll

            val moves = selectMovesWithCapacity(best1, groupPart).persist(StorageLevel.MEMORY_AND_DISK)
            val movesCount = moves.count()
            println(s"[REFINE] iter=${iter + 1}/${cfg.maxIters} moves=$movesCount")

            if (movesCount == 0) {
                  moves.unpersist()
                  keepGoing = false
            } else {
                  val updated = groupPart
                        .join(moves, Seq("gid"), "left")
                        .withColumn("part", coalesce(col("toPart"), col("part")))
                        .drop("toPart")
                        .repartition($"gid")
                        .localCheckpoint()

                  moves.unpersist()
                  groupPart.unpersist()
                  groupPart = updated
            }

            iter += 1
      }

      val updatedGroupPart = groupPart




      val refinedNodes = nodesDF
            .drop(partCol)
            .join(updatedGroupPart.select($"gid", $"part"), nodesDF(groupCol).cast("string") === updatedGroupPart("gid"), "left")
            .drop(updatedGroupPart("gid"))
            .withColumnRenamed("part", partCol)

      nodeToGroup.unpersist()
      groupSize.unpersist()
      groupEdgesDir.unpersist()
      groupPart0.unpersist()
      updatedGroupPart.unpersist()

      refinedNodes

      }
}
