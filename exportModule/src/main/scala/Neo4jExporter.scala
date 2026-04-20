package exportModule

import org.apache.spark.sql.SparkSession
import scala.concurrent.{Future, Await}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.Duration

object Neo4jExporter {

  def run(
    spark: SparkSession,
    outputDir: String,
    uri: String,
    user: String,
    pass: String
  ): Unit = {

    val totalStart = System.currentTimeMillis()

    // ── Shared Neo4j reader ────────────────────────────────────────────────
    def neo4jRead(query: String, count: Long) = spark.read
      .format("org.neo4j.spark.DataSource")
      .option("url", uri)
      .option("authentication.type", "basic")
      .option("authentication.basic.username", user)
      .option("authentication.basic.password", pass)
      .option("query", query)
      .option("partitions", "32")
      .option("batch.size", "50000")
      .option("query.count", count.toString)
      .load()

    // ── Count helper ───────────────────────────────────────────────────────
    def getCount(countQuery: String): Long =
      spark.read
        .format("org.neo4j.spark.DataSource")
        .option("url", uri)
        .option("authentication.type", "basic")
        .option("authentication.basic.username", user)
        .option("authentication.basic.password", pass)
        .option("query", countQuery)
        .load()
        .first()
        .getLong(0)

    // ── Fetch counts upfront ───────────────────────────────────────────────
    println("[Export] Fetching counts...")
    val nodeCount = getCount("MATCH (n) RETURN count(n) AS c")
    val relCount  = getCount("MATCH ()-[r]->() RETURN count(r) AS c")
    println(s"[Export] Nodes: $nodeCount | Relations: $relCount")

    // ══════════════════════════════════════════════════════════════════════
    // PARALLEL EXPORT — nodes and relations at the same time
    // ══════════════════════════════════════════════════════════════════════
    println("[Export] Starting parallel export...")

    val nodesFuture = Future {
      val start = System.currentTimeMillis()
      println("[Export] Processing Nodes...")

      neo4jRead(
        """MATCH (n)
          |RETURN
          |  id(n)                                                     AS node_ID,
          |  labels(n)[0]                                              AS labels,
          |  coalesce(n.gGroup,       'g_OTHER')                       AS g_group,
          |  coalesce(n.gGroupMerged, 'gM:OTHER')                      AS g_group_merged,
          |  coalesce(n.mergedKey,    'nodes[UNMATCHED]|edges[NONE]')  AS g_group_merged_key,
          |  properties(n)                                             AS props
        """.stripMargin,
        nodeCount
      ).selectExpr(
        "node_ID",
        "labels",
        "g_group",
        "g_group_merged",
        "g_group_merged_key",
        "to_json(props) AS properties_json"
      ).write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(s"$outputDir/nodes_annotated.parquet")

      val elapsed = (System.currentTimeMillis() - start) / 1000.0
      println(f"[Export] Nodes written   → $outputDir/nodes_annotated.parquet   [${elapsed}%.2fs]")
      elapsed
    }

    val relsFuture = Future {
      val start = System.currentTimeMillis()
      println("[Export] Processing Relations...")

      neo4jRead(
        """MATCH (s)-[r]->(t)
          |RETURN
          |  id(r)                                        AS rel_ID,
          |  id(s)                                        AS src_ID,
          |  id(t)                                        AS dst_ID,
          |  type(r)                                      AS rel_Type,
          |  coalesce(s.gGroupMerged, 'gM:OTHER')         AS src_g_group_merged,
          |  coalesce(t.gGroupMerged, 'gM:OTHER')         AS dst_g_group_merged,
          |  properties(r)                                AS props
        """.stripMargin,
        relCount
      ).selectExpr(
        "rel_ID",
        "src_ID",
        "dst_ID",
        "rel_Type",
        "src_g_group_merged",
        "dst_g_group_merged",
        "to_json(props) AS rel_properties_json"
      ).write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(s"$outputDir/relations_annotated.parquet")

      val elapsed = (System.currentTimeMillis() - start) / 1000.0
      println(f"[Export] Relations written → $outputDir/relations_annotated.parquet [${elapsed}%.2fs]")
      elapsed
    }

    // ── Wait for both to finish ────────────────────────────────────────────
    val nodesTime = Await.result(nodesFuture, Duration.Inf)
    val relsTime  = Await.result(relsFuture,  Duration.Inf)
    val totalTime = (System.currentTimeMillis() - totalStart) / 1000.0

    println("─" * 60)
    println(s"[Export] SUCCESS")
    println(f"  Nodes time     : ${nodesTime}%.2fs")
    println(f"  Relations time : ${relsTime}%.2fs")
    println(f"  Total time     : ${totalTime}%.2fs")
    println("─" * 60)
  }
}