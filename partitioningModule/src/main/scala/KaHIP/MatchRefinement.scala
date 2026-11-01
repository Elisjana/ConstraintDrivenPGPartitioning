package partitioningModule

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import scala.collection.mutable

object MatchRefinement {

  case class Config(k: Int, imbalance: Double = 0.10, maxRounds: Int = 40, seed: Long = 42L, alpha: Option[Double] = None)

  private case class Pattern(mult: Int, sides: Array[(Array[Int], Array[Int])])

  def refine(
      spark: SparkSession,
      nodePartDF: DataFrame,
      nodesParquetPath: String,
      relsParquetPath: String,
      constraintsPath: String,
      cfg: Config
  ): DataFrame = {
    import spark.implicits._
    val k = cfg.k

    val labelCode = mutable.HashMap[String, Int]()
    def code(s: String): Int = labelCode.getOrElseUpdate(if (s == null) "" else s, labelCode.size)

    val nodeRows = spark.read.parquet(nodesParquetPath)
      .select(col("node_ID").cast("long").as("node_ID"), col("label"))
      .dropDuplicates("node_ID")
      .join(nodePartDF.select(col("node_ID").cast("long").as("node_ID"), col("partition").cast("int").as("partition")), Seq("node_ID"))
      .orderBy("node_ID")
    val idsB = mutable.ArrayBuilder.make[Long]; val labB = mutable.ArrayBuilder.make[Int]; val partB = mutable.ArrayBuilder.make[Int]
    nodeRows.toLocalIterator().forEachRemaining { r: Row =>
      idsB += r.getLong(0); labB += code(r.getString(1)); partB += r.getInt(2)
    }
    val ids = idsB.result(); val nodeLab = labB.result(); val start = partB.result()
    val n = ids.length
    def index(id: Long): Int = java.util.Arrays.binarySearch(ids, id)

    val relCode = mutable.HashMap[String, Int]()
    val uB = mutable.ArrayBuilder.make[Int]; val vB = mutable.ArrayBuilder.make[Int]; val tB = mutable.ArrayBuilder.make[Int]
    spark.read.parquet(relsParquetPath)
      .select(col("src_ID").cast("long"), col("dst_ID").cast("long"), col("rel_Type"))
      .toLocalIterator().forEachRemaining { r: Row =>
        if (!r.isNullAt(0) && !r.isNullAt(1)) {
          val a = index(r.getLong(0)); val b = index(r.getLong(1))
          if (a >= 0 && b >= 0) { uB += a; vB += b; tB += relCode.getOrElseUpdate(r.getString(2), relCode.size) }
        }
      }
    val u = uB.result(); val v = vB.result(); val relType = tB.result()
    val m = u.length
    val deg = new Array[Double](n)
    var e = 0
    while (e < m) { deg(u(e)) += 1; deg(v(e)) += 1; e += 1 }
    val alpha = cfg.alpha.getOrElse(if (m > 0) n.toDouble / m else 1.0)
    val w = Array.tabulate(n)(i => 1.0 + alpha * deg(i))
    println(f"[MREFINE] n=$n m=$m k=$k alpha=$alpha%.4f imbalance=${cfg.imbalance}%.2f")

    case class PE(src: String, dst: String, label: String, ls: String, ld: String)
    val cons = spark.read.json(s"file://$constraintsPath").select(col("lhs")).collect().map { r =>
      val lhs = r.getStruct(0)
      val labOf = lhs.getAs[Seq[Row]]("nodes").map(nd => nd.getAs[String]("var") -> nd.getAs[String]("label")).toMap
      lhs.getAs[Seq[Row]]("edges").map { ed =>
        val s = ed.getAs[String]("src"); val d = ed.getAs[String]("dst")
        PE(s, d, ed.getAs[String]("label"), labOf.getOrElse(s, ""), labOf.getOrElse(d, ""))
      }.toVector
    }
    val grouped = cons.filter(es => es.size == 1 || es.size == 2)
      .groupBy(es => es.map(p => s"${p.src}|${p.dst}|${p.label}|${p.ls}|${p.ld}").sorted.mkString(";"))
    val patterns: Array[Pattern] = grouped.values.map { group =>
      val es = group.head
      val center =
        if (es.size == 1) es(0).src
        else (Set(es(0).src, es(0).dst) intersect Set(es(1).src, es(1).dst)).head
      val sides = es.map { p =>
        val tc = relCode.getOrElse(p.label, -1); val lsc = labelCode.getOrElse(p.ls, -1); val ldc = labelCode.getOrElse(p.ld, -1)
        val xs = mutable.ArrayBuilder.make[Int]; val os = mutable.ArrayBuilder.make[Int]
        var i = 0
        while (i < m) {
          if (relType(i) == tc && nodeLab(u(i)) == lsc && nodeLab(v(i)) == ldc) {
            val (x, o) = if (p.src == center) (u(i), v(i)) else (v(i), u(i))
            if (x != o) { xs += x; os += o }
          }
          i += 1
        }
        (xs.result(), os.result())
      }.toArray
      Pattern(group.size, sides)
    }.toArray
    println(s"[MREFINE] ${cons.length} constraints -> ${patterns.length} distinct LHS patterns " +
      s"(multiplicities ${patterns.map(_.mult).mkString(",")}; pattern-edge sizes ${patterns.map(_.sides.map(_._1.length).mkString("/")).mkString(", ")})")

    def gains(P: Array[Int]): (Array[Double], Double) = {
      val G = new Array[Double](n * k)
      var kept = 0.0
      for (pat <- patterns) {
        val mult = pat.mult.toDouble
        val Ns = pat.sides.map { case (x, o) =>
          val N = new Array[Double](n * k); var i = 0
          while (i < x.length) { N(x(i) * k + P(o(i))) += 1; i += 1 }
          N
        }
        val prod =
          if (Ns.length == 1) Ns(0)
          else { val a = new Array[Double](n * k); var i = 0; while (i < a.length) { a(i) = Ns(0)(i) * Ns(1)(i); i += 1 }; a }
        val cur = new Array[Double](n)
        var vv = 0
        while (vv < n) {
          val c = prod(vv * k + P(vv)); cur(vv) = c; kept += mult * c
          var q = 0; while (q < k) { G(vv * k + q) += mult * (prod(vv * k + q) - c); q += 1 }
          vv += 1
        }
        val sub = new Array[Double](n)
        var si = 0
        while (si < pat.sides.length) {
          val (x, o) = pat.sides(si)
          val oth = if (Ns.length == 1) null else Ns(1 - si)
          var i = 0
          while (i < x.length) {
            val px = P(x(i))
            val value = if (oth == null) 1.0 else oth(x(i) * k + px)
            G(o(i) * k + px) += mult * value
            if (P(o(i)) == px) sub(o(i)) += mult * value
            i += 1
          }
          si += 1
        }
        vv = 0
        while (vv < n) { val s = sub(vv); if (s != 0) { var q = 0; while (q < k) { G(vv * k + q) -= s; q += 1 } }; vv += 1 }
      }
      var vv = 0
      while (vv < n) { G(vv * k + P(vv)) = 0.0; vv += 1 }
      (G, kept)
    }

    val cap = (1 + cfg.imbalance) * w.sum / k
    val rng = new scala.util.Random(cfg.seed)
    var P = start.clone()
    var (g, kept) = gains(P)
    val kept0 = kept
    var frac = 0.5
    var round = 0
    var done = false
    while (!done && round < cfg.maxRounds) {
      round += 1
      val bestQ = new Array[Int](n); val bestG = new Array[Double](n)
      var vv = 0
      while (vv < n) {
        var q = 0; var bq = P(vv); var bg = 0.0
        while (q < k) { val x = g(vv * k + q); if (x > bg) { bg = x; bq = q }; q += 1 }
        bestQ(vv) = bq; bestG(vv) = bg; vv += 1
      }
      val cand = (0 until n).filter(i => bestG(i) > 0 && rng.nextDouble() < frac).toArray
      if (cand.isEmpty) {
        if (frac >= 1.0) done = true else frac = math.min(1.0, frac * 2)
      } else {
        val load = new Array[Double](k)
        vv = 0; while (vv < n) { load(P(vv)) += w(vv); vv += 1 }
        val used = new Array[Double](k)
        val sorted = cand.sortBy(i => -bestG(i))
        val moves = sorted.filter { i =>
          val q = bestQ(i)
          if (load(q) + used(q) + w(i) <= cap) { used(q) += w(i); true } else false
        }
        if (moves.isEmpty) done = true
        else {
          val Pn = P.clone()
          moves.foreach(i => Pn(i) = bestQ(i))
          val (gn, keptn) = gains(Pn)
          if (keptn > kept) { P = Pn; g = gn; kept = keptn }
          else { frac /= 2; if (frac < 0.01) done = true }
        }
      }
    }
    println(f"[MREFINE] kept matches ${kept0}%,.0f -> ${kept}%,.0f (+${100 * (kept - kept0) / math.max(kept0, 1)}%.1f%%) in $round rounds")
    val loads = new Array[Double](k); var vv = 0; while (vv < n) { loads(P(vv)) += w(vv); vv += 1 }
    println(f"[MREFINE] partition weight / average: ${loads.map(l => l * k / w.sum).map(x => f"$x%.3f").mkString(" ")}")

    spark.sparkContext.parallelize(ids.indices.map(i => (ids(i), P(i))), 64).toDF("node_ID", "partition")
  }
}
