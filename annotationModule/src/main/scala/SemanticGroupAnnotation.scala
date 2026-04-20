package annotationModule

import scala.io.Source
import scala.util.Try
import scala.collection.mutable
import scala.collection.JavaConverters._

import org.neo4j.driver._
import com.typesafe.config.{Config, ConfigFactory}
import java.io.File
import java.util.{ArrayList => JList}

import org.apache.spark.sql.{SparkSession, Row, SaveMode}
import org.apache.spark.sql.types._

object SemanticGroupAnnotation {

  // ── Config ────────────────────────────────────────────────────────────────
  val conf: Config = {
    val file = new File(System.getProperty("user.dir") + "/../conf/application.conf")
    if (!file.exists()) throw new RuntimeException(s"Config NOT FOUND: ${file.getAbsolutePath}")
    ConfigFactory.parseFile(file).resolve()
  }

  val readBatchSize  : Int = Try(conf.getInt("query-tuning.readBatchSize")).getOrElse(50000)
  val writeBatchSize : Int = Try(conf.getInt("query-tuning.writeBatchSize")).getOrElse(100000)
  val parallelism    : Int = Try(conf.getInt("query-tuning.parallelism")).getOrElse(4)
  val outputPartitions: Int = parallelism * 2

  val sparkMaster: String =
    Try(conf.getString("sparkParquet.master")).getOrElse(s"local[$parallelism]")


  lazy val spark: SparkSession = SparkSession.builder()
        .appName("SemanticGroupAnnotation")
        .master(sparkMaster)
        .config("spark.driver.host",              "139.91.183.76")  
        .config("spark.driver.bindAddress",       "139.91.183.76")  
        .config("spark.local.dir",                "/mnt/fast/spark-tmp") 
        .config("spark.driver.memory",    "8g")
        .config("spark.driver.maxResultSize", "4g")
        .config("spark.executor.instances",   "4")
        .config("spark.executor.memory",  "32g")
        .config("spark.executor.cores",   "8")
        .config("spark.sql.shuffle.partitions", outputPartitions.toString)
        .config("spark.sql.parquet.mergeSchema",  "false")           
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()

  // ── Domain model ──────────────────────────────────────────────────────────
  final case class CNode(varName: String, label: String)
  final case class CEdge(varName: String, label: String, src: String, dst: String)
  final case class Side(nodes: Vector[CNode], edges: Vector[CEdge])
  final case class ConstraintObj(id: String, dataset: String, ctype: String, lhs: Side, rhs: Side)

  final case class Ann(
    gGroup      : String,
    gGroupMerged: String,
    mergedKey   : String
  )

  val UNMATCHED_GROUP      = "g_OTHER"
  val UNMATCHED_MERGED     = "gM:OTHER"
  val UNMATCHED_MERGED_KEY = "nodes[UNMATCHED]|edges[NONE]"

  // ── Schemas ───────────────────────────────────────────────────────────────
  val nodeSchema: StructType = StructType(Seq(
    StructField("node_ID",            LongType,   nullable = false),
    StructField("labels",             StringType, nullable = true),
    StructField("g_group",            StringType, nullable = false),
    StructField("g_group_merged",     StringType, nullable = false),
    StructField("g_group_merged_key", StringType, nullable = false),
    StructField("properties_json",    StringType, nullable = true)
  ))

  val relSchema: StructType = StructType(Seq(
    StructField("rel_ID",              LongType,   nullable = false),
    StructField("src_ID",              LongType,   nullable = true),
    StructField("dst_ID",              LongType,   nullable = true),
    StructField("rel_Type",            StringType, nullable = true),
    StructField("rel_properties_json", StringType, nullable = true)
  ))

  // ── MAIN ──────────────────────────────────────────────────────────────────
  def run(
    driver     : Driver,
    dbName     : String,
    constraints: Vector[ConstraintObj],
    outputDir  : String
  ): Unit = {

    val nodesOut = s"$outputDir/nodes_annotated.parquet"
    val relsOut  = s"$outputDir/relations_annotated.parquet"
    deleteRecursively(nodesOut)
    deleteRecursively(relsOut)

    println("[run] building annotation index...")
    val nodeIdx = buildAnnotationIndex(driver, dbName, constraints)
    println(s"[run] index ready: ${nodeIdx.size} annotated node IDs")

    println("[run] streaming nodes...")
    val nodeSession = driver.session(SessionConfig.forDatabase(dbName))
    try   streamNodes(nodeSession, nodeIdx, nodesOut)
    finally nodeSession.close()

    println("[run] streaming rels...")
    val relSession = driver.session(SessionConfig.forDatabase(dbName))
    try   streamRels(relSession, relsOut)
    finally relSession.close()

    spark.stop()
    println(s"[run] Done → $nodesOut")
    println(s"[run] Done → $relsOut")
  }

  // ── Βήμα 1: Annotation index ──────────────────────────────────────────────
  // Λογική:
  // - Κάθε μοναδικό LHS pattern → 1 group (g:hash(lhsSig))
  // - LHS query τρέχει ΜΟΝΟ ΜΙΑ ΦΟΡΑ ανά μοναδικό LHS pattern
  // - RHS query τρέχει για κάθε constraint αλλά ΜΟΝΟ για τα νέα nodes
  //   (nodes που δεν εμφανίζονται στο LHS) → μπαίνουν στο ίδιο group
  private def buildAnnotationIndex(
    driver     : Driver,
    dbName     : String,
    constraints: Vector[ConstraintObj]
  ): mutable.HashMap[Long, Ann] = {

    val domMap       = buildDominanceMap(constraints)
    val nodeIdx      = mutable.HashMap.empty[Long, Ann]
    val lhsCache     = mutable.HashMap.empty[String, Ann]  // lhsSig → Ann
    val processedLhs = mutable.HashSet.empty[String]        // sigs που έχουν τρέξει

    val session = driver.session(SessionConfig.forDatabase(dbName))
    try {
      constraints.zipWithIndex.foreach { case (c, ci) =>
        val lhsSig = lhsSignature(c.lhs)
        if (lhsSig.nonEmpty && lhsSig != "nodes[]|edges[]" && c.lhs.nodes.nonEmpty) {

          // Βρες ή δημιούργησε το Ann για αυτό το LHS pattern
          // Ίδιο LHS sig = ίδιο Ann = ίδιο group
          val ann = lhsCache.getOrElseUpdate(lhsSig, {
            val gid       = s"g:${hashHex(lhsSig)}"
            val mergedKey = domMap.getOrElse(lhsSig, lhsSig)
            val gMerged   = s"gM:${hashHex(mergedKey)}"
            Ann(gid, gMerged, mergedKey)
          })

          // ── LHS: τρέχει ΜΟΝΟ ΜΙΑ ΦΟΡΑ ανά μοναδικό pattern ────────────
          if (!processedLhs.contains(lhsSig)) {
            processedLhs.add(lhsSig)
            c.lhs.nodes.map(_.varName).distinct.foreach { nVar =>
              runNodeQuery(session, c.lhs, nVar, ann, nodeIdx)
            }
            println(s"[index] ${ci + 1}/${constraints.size} ${c.id} | LHS ran | total=${nodeIdx.size}")
          } else {
            println(s"[index] ${ci + 1}/${constraints.size} ${c.id} | LHS skip (ίδιο pattern)")
          }

          // ── RHS: τρέχει για κάθε constraint ─────────────────────────────
          // Αλλά ΜΟΝΟ για nodes που δεν υπάρχουν στο LHS
          // Αυτά τα νέα nodes μπαίνουν στο ΙΔΙΟ group με το LHS
          val lhsVarNames = c.lhs.nodes.map(_.varName).toSet
          val newRhsVars  = c.rhs.nodes
            .filter(n => !lhsVarNames.contains(n.varName))
            .map(_.varName)
            .distinct

          if (newRhsVars.nonEmpty) {
            newRhsVars.foreach { nVar =>
              runNodeQuery(session, c.rhs, nVar, ann, nodeIdx)
            }
            println(s"[index] ${ci + 1}/${constraints.size} ${c.id} | RHS new nodes indexed | total=${nodeIdx.size}")
          }
        }
      }
    } finally session.close()

    nodeIdx
  }

  // ── Helper: τρέχει query με pagination για ένα node variable ─────────────
  private def runNodeQuery(
    session : Session,
    side    : Side,
    nVar    : String,
    ann     : Ann,
    nodeIdx : mutable.HashMap[Long, Ann]
  ): Unit = {
    var skip    = 0
    var hasMore = true
    while (hasMore) {
      val q = buildNodeIdQueryForVar(side, nVar, skip, readBatchSize)
      if (q.isEmpty) { hasMore = false }
      else {
        val fetched = session.readTransaction(new TransactionWork[Int] {
          def execute(tx: Transaction): Int = {
            val cur = tx.run(q)
            var n = 0
            while (cur.hasNext) {
              val id = cur.next().get("nid").asLong()
              // Βάζει στο HashMap — αν υπάρχει ήδη κρατά το πιο specific
              nodeIdx.get(id) match {
                case Some(existing) =>
                  if (ann.mergedKey.length > existing.mergedKey.length)
                    nodeIdx(id) = ann
                case None =>
                  nodeIdx(id) = ann
              }
              n += 1
            }
            n
          }
        })
        skip    += fetched
        hasMore  = fetched >= readBatchSize
      }
    }
  }

  // ── Query builder ─────────────────────────────────────────────────────────
  private def buildNodeIdQueryForVar(
    side : Side,
    nVar : String,
    skip : Int,
    limit: Int
  ): String = {
    if (side.nodes.isEmpty) return ""
    val pattern = buildAnchoredPattern(side)
    s"""MATCH $pattern
       |RETURN DISTINCT id($nVar) AS nid
       |ORDER BY nid SKIP $skip LIMIT $limit""".stripMargin
  }

  // ── Βήμα 2a: Stream nodes → Parquet ──────────────────────────────────────
  private def streamNodes(
    session   : Session,
    nodeIdx   : mutable.HashMap[Long, Ann],
    outputPath: String
  ): Long = {
    var lastId     = -1L
    var total      = 0L
    var firstWrite = true
    val buf        = new JList[Row](writeBatchSize)

    def flush(): Unit = if (!buf.isEmpty) {
      spark.createDataFrame(buf, nodeSchema)
        .coalesce(outputPartitions)
        .write
        .mode(if (firstWrite) SaveMode.Overwrite else SaveMode.Append)
        .parquet(outputPath)
      firstWrite = false
      total += buf.size
      println(s"  [nodes] written=$total")
      buf.clear()
    }

    var hasMore = true
    while (hasMore) {
      val cursor = lastId
      val batch = session.readTransaction(new TransactionWork[Vector[(Long, String, String)]] {
        def execute(tx: Transaction): Vector[(Long, String, String)] =
          tx.run(
            s"""MATCH (n) WHERE id(n) > $$lastId
               |RETURN id(n) AS nid, labels(n) AS lbls, properties(n) AS props
               |ORDER BY id(n) LIMIT $readBatchSize""".stripMargin,
            Values.parameters("lastId", java.lang.Long.valueOf(cursor))
          ).list().asScala.map { r =>
            (r.get("nid").asLong(),
             r.get("lbls").asList((v: Value) => v.asString()).asScala.mkString(":"),
             propsToJson(r.get("props").asMap((v: Value) => v.asObject())))
          }.toVector
      })

      if (batch.isEmpty) {
        hasMore = false
      } else {
        batch.foreach { case (id, lbls, props) =>
          val ann = nodeIdx.getOrElse(id, null)
          val (grp, gMerged, gKey) =
            if (ann != null) (ann.gGroup, ann.gGroupMerged, ann.mergedKey)
            else             (UNMATCHED_GROUP, UNMATCHED_MERGED, UNMATCHED_MERGED_KEY)
          buf.add(Row(id, lbls, grp, gMerged, gKey, props))
        }
        lastId = batch.last._1
        if (buf.size >= writeBatchSize) flush()
        if (batch.size < readBatchSize) hasMore = false
      }
    }
    flush()
    total
  }

  // ── Βήμα 2b: Stream rels → Parquet ───────────────────────────────────────
  private def streamRels(
    session   : Session,
    outputPath: String
  ): Long = {
    var lastId     = -1L
    var total      = 0L
    var firstWrite = true
    val buf        = new JList[Row](writeBatchSize)

    def flush(): Unit = if (!buf.isEmpty) {
      spark.createDataFrame(buf, relSchema)
        .coalesce(outputPartitions)
        .write
        .mode(if (firstWrite) SaveMode.Overwrite else SaveMode.Append)
        .parquet(outputPath)
      firstWrite = false
      total += buf.size
      println(s"  [rels] written=$total")
      buf.clear()
    }

    var hasMore = true
    while (hasMore) {
      val cursor = lastId
      val batch = session.readTransaction(new TransactionWork[Vector[(Long, Long, Long, String, String)]] {
        def execute(tx: Transaction): Vector[(Long, Long, Long, String, String)] =
          tx.run(
            s"""MATCH (a)-[r]->(b) WHERE id(r) > $$lastId
               |RETURN id(r) AS rid, id(a) AS src, id(b) AS dst,
               |       type(r) AS rtype, properties(r) AS props
               |ORDER BY id(r) LIMIT $readBatchSize""".stripMargin,
            Values.parameters("lastId", java.lang.Long.valueOf(cursor))
          ).list().asScala.map { r =>
            (r.get("rid").asLong(), r.get("src").asLong(), r.get("dst").asLong(),
             r.get("rtype").asString(),
             propsToJson(r.get("props").asMap((v: Value) => v.asObject())))
          }.toVector
      })

      if (batch.isEmpty) {
        hasMore = false
      } else {
        batch.foreach { case (rid, src, dst, rtype, props) =>
          buf.add(Row(rid, src, dst, rtype, props))
        }
        lastId = batch.last._1
        if (buf.size >= writeBatchSize) flush()
        if (batch.size < readBatchSize) hasMore = false
      }
    }
    flush()
    total
  }

  // ── Signature logic ───────────────────────────────────────────────────────
  def lhsSignature(side: Side): String = {
    val v2l      = side.nodes.map(n => n.varName -> n.label).toMap
    val nodePart = side.nodes.map(_.label).distinct.sorted.mkString(",")
    val edgePart = side.edges.map { e =>
      s"${v2l.getOrElse(e.src, e.src)}-${e.label.toUpperCase}->${v2l.getOrElse(e.dst, e.dst)}"
    }.distinct.sorted.mkString("|")
    if (nodePart.isEmpty && edgePart.isEmpty) ""
    else s"nodes[$nodePart]|edges[$edgePart]"
  }

  def buildDominanceMap(constraints: Vector[ConstraintObj]): Map[String, String] = {
    val sigs   = constraints.map(c => lhsSignature(c.lhs))
      .filter(s => s.nonEmpty && s != "nodes[]|edges[]").distinct
    val dom    = mutable.Map[String, String]()
    val sorted = sigs.sortBy(_.length).reverse
    for (i <- sorted.indices) {
      val parentSig   = sorted(i)
      val parentNodes = sigNodes(parentSig)
      for (j <- (i + 1) until sorted.length) {
        val childSig   = sorted(j)
        val childNodes = sigNodes(childSig)
        if (childNodes.nonEmpty && childNodes == parentNodes)
          dom(childSig) = dom.getOrElse(parentSig, parentSig)
      }
    }
    dom.toMap
  }

  private def sigNodes(sig: String): Set[String] =
    sig.split('|')(0).replaceAll("nodes\\[|\\]", "").split(",").filter(_.nonEmpty).toSet

  def hashHex(s: String): String =
    f"${scala.util.hashing.MurmurHash3.stringHash(s)}%08x"

  // ── Cypher pattern builder ────────────────────────────────────────────────
  private def buildAnchoredPattern(side: Side): String = {
    val anchor = chooseAnchor(side)
    val parts  = Vector(s"(${anchor.varName}:${anchor.label})") ++
      side.nodes.filterNot(_.varName == anchor.varName).map(n => s"(${n.varName}:${n.label})") ++
      side.edges.map(e => s"(${e.src})-[${e.varName}:${e.label}]->(${e.dst})")
    parts.mkString(", ")
  }

  private def chooseAnchor(side: Side): CNode = {
    val deg = mutable.Map[String, Int]().withDefaultValue(0)
    side.edges.foreach { e => deg(e.src) += 1; deg(e.dst) += 1 }
    side.nodes.sortBy(n => (-deg(n.varName), -n.label.length, n.varName)).head
  }

  // ── Constraint loading ────────────────────────────────────────────────────
  def loadConstraints(path: String, echo: Boolean = false): Vector[ConstraintObj] = {
    val src = Source.fromFile(path, "UTF-8")
    try {
      val text   = src.mkString
      val chunks =
        if (text.trim.startsWith("{")) splitJsonObjects(text)
        else text.split("\n").toVector.filter(_.trim.nonEmpty)
      val parsed = chunks.flatMap(parseConstraint)
      if (echo) println(s"[load] ${parsed.size} constraints (skipped ${chunks.size - parsed.size})")
      parsed
    } finally src.close()
  }

  private def splitJsonObjects(text: String): Vector[String] = {
    val out   = mutable.ArrayBuffer[String]()
    var depth = 0; var i = 0; var start = -1
    var inStr = false; var escaped = false
    while (i < text.length) {
      val c = text.charAt(i)
      if (inStr) {
        if (escaped) escaped = false
        else if (c == '\\') escaped = true
        else if (c == '"')  inStr = false
      } else {
        if      (c == '"') inStr = true
        else if (c == '{') { if (depth == 0) start = i; depth += 1 }
        else if (c == '}') {
          depth -= 1
          if (depth == 0 && start >= 0) { out += text.substring(start, i + 1); start = -1 }
        }
      }
      i += 1
    }
    out.toVector
  }

  private def parseConstraint(line: String): Option[ConstraintObj] =
    Try {
      val js = ujson.read(line.trim)
      def side(o: ujson.Value): Side = Side(
        o.obj.get("nodes").map(_.arr.toVector.map { n =>
          CNode(n.obj("var").str, n.obj("label").str)
        }).getOrElse(Vector.empty),
        o.obj.get("edges").map(_.arr.toVector.map { e =>
          CEdge(e.obj("var").str,
            utils.CommonUtils.normalizeRelLabel(e.obj("label").str),
            e.obj("src").str, e.obj("dst").str)
        }).getOrElse(Vector.empty)
      )
      ConstraintObj(
        js.obj("id").str,
        js.obj.get("dataset").map(_.str).getOrElse("unk"),
        js.obj.get("type").map(_.str).getOrElse("GGD"),
        side(js("lhs")), side(js("rhs"))
      )
    } match {
      case scala.util.Success(c) => Some(c)
      case scala.util.Failure(e) =>
        val idHint = Try(ujson.read(line.trim).obj("id").str).getOrElse("<unknown>")
        println(s"[load] WARN skipped '$idHint': ${e.getMessage}")
        None
    }

  // ── I/O helpers ───────────────────────────────────────────────────────────
  private def propsToJson(map: java.util.Map[String, AnyRef]): String = {
    val sb = new StringBuilder("{")
    var first = true
    map.entrySet().iterator().asScala.foreach { entry =>
      if (!first) sb.append(",")
      first = false
      sb.append("\"").append(escapeJson(entry.getKey)).append("\":")
      entry.getValue match {
        case null                 => sb.append("null")
        case s: String            => sb.append("\"").append(escapeJson(s)).append("\"")
        case n: java.lang.Number  => sb.append(n.toString)
        case b: java.lang.Boolean => sb.append(b.toString)
        case other                => sb.append("\"").append(escapeJson(other.toString)).append("\"")
      }
    }
    sb.append("}").toString()
  }

  private def escapeJson(s: String): String =
    s.replace("\\", "\\\\").replace("\"", "\\\"")
     .replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")

  private def deleteRecursively(pathStr: String): Unit = {
    val f = new File(pathStr)
    if (!f.exists()) return
    def loop(file: File): Unit = {
      if (file.isDirectory) Option(file.listFiles()).foreach(_.foreach(loop))
      file.delete()
    }
    loop(f)
  }
}