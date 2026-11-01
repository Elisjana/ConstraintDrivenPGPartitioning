package annotationModule

import java.io.{File, PrintWriter}
import scala.sys.process._
import scala.util.Try
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel

object MatchDrivenAnnotation {

  private val conf = SemanticGroupAnnotation.conf

  case class PatEdge(srcVar: String, dstVar: String, label: String, srcLabel: String, dstLabel: String)

  def run(
      spark: SparkSession,
      constraints: Vector[ConstraintObj],
      graph: SparkGraph
  ): (DataFrame, SparkGraph, DataFrame) = {
    import spark.implicits._

    val t0       = System.currentTimeMillis()
    val nGroups  = Try(conf.getInt("annotation.match.groups")).getOrElse(1024)
    val dataset  = Try(conf.getString("activeDataset")).getOrElse("")
    val damping  = Try(conf.getString(s"annotation.match.damping.$dataset"))
      .orElse(Try(conf.getString("annotation.match.damping")))
      .getOrElse("none")
    val gpmetis  = Try(conf.getString("annotation.match.gpmetisPath")).getOrElse("gpmetis")
    val workDir  = Try(conf.getString("annotation.match.workDir")).getOrElse(s"${Try(conf.getString("paths.output")).getOrElse("./output")}/match_annotation")
    new File(workDir).mkdirs()

    println("=" * 70)
    println(s"MATCH-DRIVEN ANNOTATION: groups=$nGroups damping=$damping gpmetis=$gpmetis")
    println("=" * 70)

    val nodes = graph.nodesDf.select(col("node_ID").cast("long"), col("label")).persist(StorageLevel.MEMORY_AND_DISK)
    val rels  = graph.relationsData.select(col("rel_ID").cast("long"), col("src_ID").cast("long"), col("dst_ID").cast("long"), col("rel_Type"))

   
    val relsL = rels
      .join(nodes.select(col("node_ID").as("src_ID"), col("label").as("sl")), Seq("src_ID"))
      .join(nodes.select(col("node_ID").as("dst_ID"), col("label").as("dl")), Seq("dst_ID"))
      .persist(StorageLevel.MEMORY_AND_DISK)

    def lhsEdges(c: ConstraintObj): Vector[PatEdge] = {
      val lab = c.lhs.nodes.map(n => n.varName -> n.label).toMap
      c.lhs.edges.map(e => PatEdge(e.src, e.dst, e.label, lab.getOrElse(e.src, ""), lab.getOrElse(e.dst, "")))
    }
    def mask(p: PatEdge) = col("rel_Type") === p.label && col("sl") === p.srcLabel && col("dl") === p.dstLabel

    val contributions: Seq[DataFrame] = constraints.flatMap { c =>
      val es = lhsEdges(c)
      es.size match {
        case 1 =>
          Seq(relsL.filter(mask(es(0))).select(col("rel_ID"), lit(1L).as("add")))
        case 2 =>
          val shared = Set(es(0).srcVar, es(0).dstVar).intersect(Set(es(1).srcVar, es(1).dstVar))
          require(shared.size == 1, s"${c.id}: 2-edge LHS must share exactly one node")
          val center = shared.head
          def centerCol(p: PatEdge) = if (p.srcVar == center) col("src_ID") else col("dst_ID")
        
          val counts = es.map(p => relsL.filter(mask(p)).groupBy(centerCol(p).as("center")).agg(count(lit(1)).as("cnt")))
          Seq(0, 1).map { i =>
            relsL.filter(mask(es(i))).select(col("rel_ID"), centerCol(es(i)).as("center"))
              .join(counts(1 - i), Seq("center"))
              .select(col("rel_ID"), col("cnt").as("add"))
          }
        case n =>
          println(s"[MATCH][WARN] ${c.id}: LHS with $n edges is not supported -- ignored for match weights")
          Seq.empty
      }
    }

    val matchCounts = contributions.reduceOption(_ union _)
      .map(_.groupBy("rel_ID").agg(sum("add").cast("long").as("matches")))
      .getOrElse(spark.emptyDataFrame.select(lit(0L).as("rel_ID"), lit(0L).as("matches")))

    val weightExpr = damping match {
      case "log" => (lit(1L) + round(lit(10.0) * log1p(col("matches")))).cast("long")
      case _     => (lit(1L) + col("matches")).cast("long")
    }
    val relWeights = rels.select("rel_ID")
      .join(matchCounts, Seq("rel_ID"), "left")
      .na.fill(0L, Seq("matches"))
      .withColumn("matchWeight", weightExpr)
      .select("rel_ID", "matches", "matchWeight")
      .persist(StorageLevel.MEMORY_AND_DISK)

    val withMatches = relWeights.filter(col("matches") > 0).count()
    println(s"[MATCH] edges taking part in >=1 LHS match: $withMatches of ${relWeights.count()}")

    
    val idx = nodes.select("node_ID").rdd.map(_.getLong(0)).zipWithIndex()
      .toDF("node_ID", "idx").persist(StorageLevel.MEMORY_AND_DISK)
    val n = idx.count()

    val und = rels.join(relWeights, Seq("rel_ID"))
      .join(idx.select(col("node_ID").as("src_ID"), col("idx").as("a0")), Seq("src_ID"))
      .join(idx.select(col("node_ID").as("dst_ID"), col("idx").as("b0")), Seq("dst_ID"))
      .filter(col("a0") =!= col("b0"))
      .select(least(col("a0"), col("b0")).as("a"), greatest(col("a0"), col("b0")).as("b"), col("matchWeight").as("w"))
      .groupBy("a", "b").agg(sum("w").cast("long").as("w"))
      .persist(StorageLevel.MEMORY_AND_DISK)

    
    val totalW = und.agg(sum("w")).first().getLong(0) * 2
    val limit  = (Int.MaxValue / 2).toLong
    val undScaled =
      if (totalW <= limit) und
      else {
        val m = und.count()
        val scale = (limit - 2 * m).toDouble / (totalW - 2 * m).toDouble
        println(f"[MATCH] scaling edge weights by $scale%.6f for 32-bit METIS (total $totalW)")
        und.withColumn("w", (lit(1L) + floor((col("w") - 1) * lit(scale))).cast("long"))
      }

    val mEdges = undScaled.count()
    val adj = undScaled.select(col("a").as("v"), col("b").as("u"), col("w"))
      .union(undScaled.select(col("b").as("v"), col("a").as("u"), col("w")))
      .groupBy("v").agg(sort_array(collect_list(struct(col("u"), col("w")))).as("nb"))
      .select(col("v"), expr("concat_ws(' ', transform(nb, x -> concat(x.u + 1, ' ', x.w)))").as("line"))
      .orderBy("v")

    val graphFile = new File(s"$workDir/match_graph.metis")
    val pw = new PrintWriter(graphFile)
    try {
      pw.println(s"$n $mEdges 001")
      var next = 0L
      adj.toLocalIterator().forEachRemaining { r =>
        val v = r.getLong(0)
        while (next < v) { pw.println(""); next += 1 }   
        pw.println(r.getString(1)); next += 1
      }
      while (next < n) { pw.println(""); next += 1 }
    } finally pw.close()
    println(s"[MATCH] wrote METIS graph n=$n m=$mEdges -> ${graphFile.getAbsolutePath}")

    val tMetis = System.currentTimeMillis()
    val metisLog = new StringBuilder
    val exit = Process(Seq(gpmetis, graphFile.getAbsolutePath, nGroups.toString, "-ufactor=30", "-seed=42"))
      .!(ProcessLogger(l => metisLog.append(l).append('\n'), l => metisLog.append(l).append('\n')))
    require(exit == 0, s"gpmetis failed (exit=$exit):\n${metisLog.takeRight(3000)}")
    println(f"[MATCH] gpmetis $nGroups%d parts in ${(System.currentTimeMillis() - tMetis) / 1000.0}%.1fs")

    val partFile = new File(s"${graphFile.getAbsolutePath}.part.$nGroups")
    val src = scala.io.Source.fromFile(partFile)
    val parts = try src.getLines().map(_.trim.toInt).toArray finally src.close()
    require(parts.length == n, s"gpmetis returned ${parts.length} parts for $n vertices")
    val partDf = spark.sparkContext.parallelize(parts.zipWithIndex.map { case (p, i) => (i.toLong, p) }.toSeq, 64)
      .toDF("idx", "part")


    val annotatedNodes = graph.nodesDf.select(col("node_ID").cast("long").as("node_ID"), col("label"), col("propsJson"))
      .join(idx, Seq("node_ID"))
      .join(partDf, Seq("idx"))
      .withColumn("g_group", concat(lit("mg_"), col("part").cast("string")))
      .withColumn("g_group_merged", concat(lit("gM:"), col("g_group")))
      .withColumn("match_source", lit("match_cluster"))
      .select("node_ID", "label", "g_group", "g_group_merged", "match_source", "propsJson")
      .persist(StorageLevel.MEMORY_AND_DISK)

    val insideShare = und.join(partDf.select(col("idx").as("a"), col("part").as("pa")), Seq("a"))
      .join(partDf.select(col("idx").as("b"), col("part").as("pb")), Seq("b"))
      .agg(sum(when(col("pa") === col("pb"), col("w")).otherwise(0L)).as("inside"), sum("w").as("all"))
      .first()
    println(f"[MATCH] ${annotatedNodes.count()} nodes in ${parts.distinct.length} groups; " +
      f"${100.0 * insideShare.getLong(0) / math.max(1L, insideShare.getLong(1))}%.1f%% of the match weight is inside a group")

    val relsWithWeight = graph.relationsData
      .join(relWeights.select("rel_ID", "matchWeight"), Seq("rel_ID"), "left")
      .na.fill(1L, Seq("matchWeight"))

    val emptyGroupRels = spark.createDataFrame(spark.sparkContext.emptyRDD[Row],
      StructType(Seq(StructField("groupA", StringType), StructField("groupB", StringType), StructField("rel_Type", StringType))))

    SemanticGroupAnnotation.annotationTimeSecs = (System.currentTimeMillis() - t0) / 1000.0
    relsL.unpersist(); und.unpersist()
    (annotatedNodes, SparkGraph(graph.nodesDf, relsWithWeight), emptyGroupRels)
  }
}
