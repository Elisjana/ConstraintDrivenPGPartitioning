package pgpartitioner

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object RefinementSpark {

    final case class Config(
        k: Int,
        maxIters: Int = 10,
        maxMovesPerIter: Int = 2000,   //20000
        minGain: Long = 1L              
    )

    /**
     * PG-SPARC refinement that preserves semantics by refining at gM (group) granularity.
     *
     * Required columns in nodesDF:
     * - nodeIdCol: Long (e.g., "node_ID")
     * - groupCol:  String (e.g., "g_group_merged")  
     * - partCol:   Int (e.g., "partition")
     *
     * Required columns in relsDF:
     * - srcCol: Long
     * - dstCol: Long
     * Optional:
     * - weightCol: Int/Long (if absent, weight=1)
     */

    def refineByGroups(
        spark: SparkSession,
        nodesDF: DataFrame,
        relsDF: DataFrame,
        cfg: Config,
        nodeIdCol: String = "node_ID",
        groupCol: String = "g_group_merged",
        partCol: String = "partition",
        srcCol: String = "uId",
        dstCol: String = "vId",
        weightColOpt: Option[String] = Some("weight")
        
    ): DataFrame = {

        import spark.implicits._

        val nodeToGroup = nodesDF
            .select(col(nodeIdCol).cast("long").as("nid"), col(groupCol).cast("string").as("gid"))
            .dropDuplicates("nid")
            .cache()

        var groupPart = nodesDF
            .select(col(groupCol).cast("string").as("gid"), col(partCol).cast("int").as("part"))
            .groupBy($"gid").agg(max($"part").as("part"))
            .cache()

        val baseEdges = {
            val e0 = relsDF
                .select(
                    col(srcCol).cast("long").as("src"),
                    col(dstCol).cast("long").as("dst"),
                    weightColOpt.map(c => col(c).cast("long").as("w")).getOrElse(lit(1L).as("w"))
                )

            val e1 = e0
                .join(broadcast(nodeToGroup).withColumnRenamed("nid", "src").withColumnRenamed("gid", "g1"), Seq("src"))
                .join(broadcast(nodeToGroup).withColumnRenamed("nid", "dst").withColumnRenamed("gid", "g2"), Seq("dst"))
                .select($"g1", $"g2", $"w")
                .filter($"g1".isNotNull && $"g2".isNotNull && $"g1" =!= $"g2")

            e1.select(
                    when($"g1" < $"g2", $"g1").otherwise($"g2").as("ga"),
                    when($"g1" < $"g2", $"g2").otherwise($"g1").as("gb"),
                    $"w"
                )
                .groupBy($"ga", $"gb")
                .agg(sum($"w").as("w"))
                .cache()
        }

        val groupEdgesDir = baseEdges
            .select(col("ga").as("g"), col("gb").as("ng"), col("w"))  
            .union(baseEdges.select(col("gb").as("g"), col("ga").as("ng"), col("w")))
            .cache()

      
        def computeBestMoves(groupPartIn: DataFrame): DataFrame = {
            val gp = groupPartIn.select($"gid".as("g"), $"part".as("curPart"))
            val np = groupPartIn.select($"gid".as("ng"), $"part".as("nPart"))

            val gWithNeighborPart = groupEdgesDir
                .join(gp, Seq("g"))
                .join(np, Seq("ng"))
                .select($"g", $"curPart", $"nPart", $"w")

    
            val wToPart = gWithNeighborPart
                .groupBy($"g", $"curPart", $"nPart")
                .agg(sum($"w").as("wTo"))
                .cache()

    
            val internal = wToPart
                .filter($"nPart" === $"curPart")
                .select($"g", $"wTo".as("internalW"))

    
            val cand = wToPart
                .filter($"nPart" =!= $"curPart")
                .join(internal, Seq("g"), "left")
                .na.fill(0L, Seq("internalW"))
                .withColumn("gain", $"wTo" - $"internalW") 
                .filter($"gain" >= lit(cfg.minGain))


            val w = Window.partitionBy($"g").orderBy($"gain".desc, $"wTo".desc)
            cand.withColumn("rn", row_number().over(w))
                .filter($"rn" === 1)
                .select($"g".as("gid"), $"curPart".as("fromPart"), $"nPart".as("toPart"), $"gain")
        }


        var iter = 0
        while (iter < cfg.maxIters) {
            val moves = computeBestMoves(groupPart).cache()
            val moveCount = moves.count()
            if (moveCount == 0) {
                moves.unpersist()
                iter = cfg.maxIters

            } else {
                val topMoves = moves
                    .orderBy(col("gain").desc)
                    .limit(cfg.maxMovesPerIter)
                    .cache()

                val topMoveCount = topMoves.count()
                if (topMoveCount == 0) {
                    moves.unpersist()
                    topMoves.unpersist()
                    iter = cfg.maxIters
                    
                }else {
                    val updated = groupPart
                        .join(topMoves.select($"gid", $"toPart"), Seq("gid"), "left")
                        .withColumn("part", coalesce($"toPart", $"part"))
                        .drop("toPart")
                        .cache()

                    groupPart.unpersist()
                    groupPart = updated

                    moves.unpersist()
                    topMoves.unpersist()

                    iter += 1
                }
            }
        }

        val refinedNodes = nodesDF
            .drop(partCol)
            .join(groupPart, nodesDF(groupCol) === groupPart("gid"), "left")
            .drop("gid")
            .withColumnRenamed("part", partCol)


        nodeToGroup.unpersist()
        baseEdges.unpersist()
        groupEdgesDir.unpersist()
        groupPart.unpersist()

        refinedNodes

    }
}