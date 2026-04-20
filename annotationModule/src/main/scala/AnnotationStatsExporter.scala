package annotationModule

import org.neo4j.driver._
import scala.collection.mutable
import scala.collection.JavaConverters._
import java.io.{File, PrintWriter}

// ═══════════════════════════════════════════════════════════════════════════════
// AnnotationStatsExporter
//
// Queries Neo4j after SemanticAnnotation has run and writes the following CSVs:
//
//   01_coverage.csv                   — total / matched / unmatched counts
//   02_other_breakdown.csv            — g_OTHER nodes broken down by label
//   03_group_distribution.csv         — every gGroup with node count + labels
//   04_fingerprints.csv               — every gGroupMerged fingerprint
//   05_membership_distribution.csv    — how many groups each node belongs to
//   06_label_complexity.csv           — avg/max/min group membership per label
//   08_constraint_participation.csv   — how many constraints contributed to each group
//
// Usage:
//   AnnotationStatsExporter.run(driver, dbName, constraints)
// ═══════════════════════════════════════════════════════════════════════════════

object AnnotationStatsExporter {

  val OUTPUT_DIR = "/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/output/stats"

  // ── Public API ─────────────────────────────────────────────────────────────

  def run(
    driver:      Driver,
    dbName:      String,
    constraints: Vector[ConstraintObj] = Vector.empty,
    outputDir:   String                = OUTPUT_DIR
  ): Unit = {
    val dir = new File(outputDir)
    if (!dir.exists()) dir.mkdirs()

    println(s"[AnnotationStatsExporter] Writing CSVs to: ${dir.getAbsolutePath}")

    val session = driver.session(SessionConfig.forDatabase(dbName))
    try {
      exportCoverage(session, dir)
      exportOtherBreakdown(session, dir)
      exportGroupDistribution(session, dir)
      exportFingerprints(session, dir)
      exportMembershipDistribution(session, dir)
      exportLabelComplexity(session, dir)
      exportConstraintParticipation(session, dir, constraints)
    } finally session.close()

    println(s"[AnnotationStatsExporter] Done. 8 CSV files written to ${dir.getAbsolutePath}")
  }

  // ── Helpers ────────────────────────────────────────────────────────────────

  private def writer(dir: File, name: String): PrintWriter =
    new PrintWriter(new File(dir, name), "UTF-8")

  private def q(s: String): String = s""""${s.replace("\"", "\"\"")}""""

  // ── 01 Coverage ────────────────────────────────────────────────────────────

  private def exportCoverage(session: Session, dir: File): Unit = {
    val res = session.run(
      """MATCH (n)
        |RETURN
        |  count(n) AS total,
        |  sum(CASE WHEN n.gGroup IS NOT NULL AND n.gGroup <> 'g_OTHER' THEN 1 ELSE 0 END) AS matched,
        |  sum(CASE WHEN n.gGroup = 'g_OTHER' OR n.gGroup IS NULL THEN 1 ELSE 0 END) AS unmatched
        |""".stripMargin
    )
    val pw = writer(dir, "01_coverage.csv")
    try {
      pw.println("metric,value")
      if (res.hasNext) {
        val r         = res.next()
        val total     = r.get("total").asLong()
        val matched   = r.get("matched").asLong()
        val unmatched = r.get("unmatched").asLong()
        val matchPct  = if (total == 0) 0.0 else matched.toDouble / total * 100
        pw.println(s"total_nodes,$total")
        pw.println(s"matched_nodes,$matched")
        pw.println(s"unmatched_nodes,$unmatched")
        pw.println(f"match_percentage,$matchPct%.2f")
        pw.println(f"unmatched_percentage,${100 - matchPct}%.2f")
      }
    } finally pw.close()
    println("[AnnotationStatsExporter]   01_coverage.csv")
  }

  // ── 02 g_OTHER breakdown ───────────────────────────────────────────────────

  private def exportOtherBreakdown(session: Session, dir: File): Unit = {
    val res = session.run(
      """MATCH (n)
        |WHERE n.gGroup = 'g_OTHER' OR n.gGroup IS NULL
        |RETURN labels(n)[0] AS label, count(n) AS node_count
        |ORDER BY node_count DESC
        |""".stripMargin
    )
    val pw = writer(dir, "02_other_breakdown.csv")
    try {
      pw.println("label,node_count")
      while (res.hasNext) {
        val r = res.next()
        pw.println(s"${q(r.get("label").asString("unknown"))},${r.get("node_count").asLong()}")
      }
    } finally pw.close()
    println("[AnnotationStatsExporter]   02_other_breakdown.csv")
  }

  // ── 03 gGroup distribution ────────────────────────────────────────────────

  private def exportGroupDistribution(session: Session, dir: File): Unit = {
    val res = session.run(
      """MATCH (n)
        |WHERE n.gGroup IS NOT NULL AND n.gGroup <> 'g_OTHER'
        |RETURN n.gGroup                       AS gGroup,
        |       count(n)                       AS node_count,
        |       collect(DISTINCT labels(n)[0]) AS labels
        |ORDER BY node_count DESC
        |""".stripMargin
    )
    val pw = writer(dir, "03_group_distribution.csv")
    try {
      pw.println("gGroup,node_count,labels")
      while (res.hasNext) {
        val r    = res.next()
        val lbls = r.get("labels")
          .asList((v: org.neo4j.driver.Value) => v.asString())
          .asScala.mkString("|")
        pw.println(s"${q(r.get("gGroup").asString())},${r.get("node_count").asLong()},${q(lbls)}")
      }
    } finally pw.close()
    println("[AnnotationStatsExporter]   03_group_distribution.csv")
  }

  // ── 04 Fingerprints ────────────────────────────────────────────────────────

  private def exportFingerprints(session: Session, dir: File): Unit = {
    val res = session.run(
      """MATCH (n)
        |WHERE n.gGroupMerged IS NOT NULL AND n.gGroupMerged <> 'gM:OTHER'
        |RETURN n.gGroupMerged                    AS gGroupMerged,
        |       n.mergedKey                       AS mergedKey,
        |       count(n)                          AS node_count,
        |       collect(DISTINCT labels(n)[0])    AS labels,
        |       size(split(n.mergedKey, '|'))     AS group_count
        |ORDER BY node_count DESC
        |""".stripMargin
    )
    val pw = writer(dir, "04_fingerprints.csv")
    try {
      pw.println("gGroupMerged,mergedKey,node_count,labels,group_count")
      while (res.hasNext) {
        val r    = res.next()
        val lbls = r.get("labels")
          .asList((v: org.neo4j.driver.Value) => v.asString())
          .asScala.mkString("|")
        val gc   = r.get("group_count").asInt()
        pw.println(
          s"${q(r.get("gGroupMerged").asString())}," +
          s"${q(r.get("mergedKey").asString())}," +
          s"${r.get("node_count").asLong()}," +
          s"${q(lbls)}," +
          s"$gc"
        )
      }
    } finally pw.close()
    println("[AnnotationStatsExporter]   04_fingerprints.csv")
  }

  // ── 05 Membership distribution ────────────────────────────────────────────

  private def exportMembershipDistribution(session: Session, dir: File): Unit = {
    val res = session.run(
      """MATCH (n)
        |WHERE n.gGroups IS NOT NULL AND n.gGroup <> 'g_OTHER'
        |RETURN size(n.gGroups) AS group_count, count(n) AS node_count
        |ORDER BY group_count ASC
        |""".stripMargin
    )
    val pw = writer(dir, "05_membership_distribution.csv")
    try {
      pw.println("group_count,node_count")
      while (res.hasNext) {
        val r = res.next()
        pw.println(s"${r.get("group_count").asInt()},${r.get("node_count").asLong()}")
      }
    } finally pw.close()
    println("[AnnotationStatsExporter]   05_membership_distribution.csv")
  }

  // ── 06 Label complexity ────────────────────────────────────────────────────

  private def exportLabelComplexity(session: Session, dir: File): Unit = {
    val res = session.run(
      """MATCH (n)
        |WHERE n.gGroups IS NOT NULL AND n.gGroup <> 'g_OTHER'
        |RETURN labels(n)[0]           AS label,
        |       count(n)               AS node_count,
        |       avg(size(n.gGroups))   AS avg_groups,
        |       max(size(n.gGroups))   AS max_groups,
        |       min(size(n.gGroups))   AS min_groups,
        |       stdev(size(n.gGroups)) AS stdev_groups
        |ORDER BY avg_groups DESC
        |""".stripMargin
    )
    val pw = writer(dir, "06_label_complexity.csv")
    try {
      pw.println("label,node_count,avg_groups,max_groups,min_groups,stdev_groups")
      while (res.hasNext) {
        val r = res.next()
        pw.println(
          s"${q(r.get("label").asString("unknown"))}," +
          s"${r.get("node_count").asLong()}," +
          f"${r.get("avg_groups").asDouble()}%.4f," +
          s"${r.get("max_groups").asInt()}," +
          s"${r.get("min_groups").asInt()}," +
          f"${r.get("stdev_groups").asDouble()}%.4f"
        )
      }
    } finally pw.close()
    println("[AnnotationStatsExporter]   06_label_complexity.csv")
  }



  // ── 08 Constraint participation per group ─────────────────────────────────
  //
  // For each gGroup hash we compute:
  //   - how many constraints have this group in their LHS signature
  //   - how many constraints have this group in their RHS
  //   - total constraints that touch this group (LHS + RHS)
  //   - the constraint IDs involved
  //
  // A constraint belongs to a group if its lhsSignature hashes to that group,
  // OR if the group was produced by an RHS walk triggered by that constraint.
  //
  // Since RHS walks reuse the LHS group, ALL constraints sharing the same
  // lhsSignature contribute to the same gGroup.
  // ──────────────────────────────────────────────────────────────────────────

  private def exportConstraintParticipation(
    session:     Session,
    dir:         File,
    constraints: Vector[ConstraintObj]
  ): Unit = {

    // Build: gGroup hash → list of constraint IDs that produced it
    // A constraint produces a group if its LHS signature hashes to that group
    val groupToConstraints = mutable.Map[String, mutable.ListBuffer[String]]()
    val groupToLhsCount    = mutable.Map[String, Int]()
    val groupToRhsCount    = mutable.Map[String, Int]()

    constraints.foreach { c =>
      val sig = SemanticAnnotation.lhsSignature(c.lhs)
      if (sig.nonEmpty) {
        val gGroup = s"g:${SemanticAnnotation.hash(sig)}"

        // LHS contribution — every constraint with this signature contributes
        groupToConstraints
          .getOrElseUpdate(gGroup, mutable.ListBuffer[String]()) += c.id
        groupToLhsCount(gGroup) =
          groupToLhsCount.getOrElse(gGroup, 0) + 1

        // RHS contribution — any RHS node that references a new pattern
        // We count RHS edges that go beyond the LHS variable set
        val lhsVarSet   = c.lhs.nodes.map(_.varName).toSet
        val rhsOnlyEdges = c.rhs.edges
          .filterNot(e => lhsVarSet(e.src) && lhsVarSet(e.dst))
        if (rhsOnlyEdges.nonEmpty) {
          groupToRhsCount(gGroup) =
            groupToRhsCount.getOrElse(gGroup, 0) + 1
        }
      }
    }

    // Also query Neo4j to get node counts per group for cross-reference
    val groupNodeCount = mutable.Map[String, Long]()
    val res = session.run(
      """MATCH (n)
        |WHERE n.gGroups IS NOT NULL
        |UNWIND n.gGroups AS g
        |RETURN g, count(*) AS cnt
        |""".stripMargin
    )
    while (res.hasNext) {
      val r = res.next()
      groupNodeCount(r.get("g").asString()) = r.get("cnt").asLong()
    }

    val pw = writer(dir, "08_constraint_participation.csv")
    try {
      pw.println("gGroup,lhs_constraint_count,rhs_constraint_count,total_constraints,node_count,constraint_ids")

      // Merge all known groups from both constraints and Neo4j
      val allGroups = (groupToConstraints.keySet ++ groupNodeCount.keySet).toList.sorted

      allGroups.foreach { g =>
        val lhsCount   = groupToLhsCount.getOrElse(g, 0)
        val rhsCount   = groupToRhsCount.getOrElse(g, 0)
        val total      = lhsCount  // total unique constraints = lhs count (each constraint has 1 LHS)
        val nodeCount  = groupNodeCount.getOrElse(g, 0L)
        val ids        = groupToConstraints.get(g).map(_.toList.sorted.mkString("|")).getOrElse("")
        pw.println(s"${q(g)},$lhsCount,$rhsCount,$total,$nodeCount,${q(ids)}")
      }
    } finally pw.close()
    println("[AnnotationStatsExporter]   08_constraint_participation.csv")
  }
}
