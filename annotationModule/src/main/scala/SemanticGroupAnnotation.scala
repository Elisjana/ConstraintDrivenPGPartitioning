package annotationModule

import scala.io.Source
import scala.util.Try
import scala.collection.mutable
import java.io.File
import org.apache.spark.sql.{SparkSession, DataFrame, Row}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.neo4j.driver._
import scala.collection.JavaConverters._
import com.typesafe.config.{Config, ConfigFactory}


case class CNode(varName: String, label: String)
case class CEdge(varName: String, label: String, src: String, dst: String)
case class Side(nodes: Vector[CNode], edges: Vector[CEdge])
case class ConstraintObj(id: String, dataset: String, kind: String, lhs: Side, rhs: Side)
case class Ann(gGroup: String, signature: String)
case class SemanticGroupRelation(groupA: String, groupB: String, rel_Type: String)

case class SparkGraph(
      nodesDf:      DataFrame,
      relationsData: DataFrame
)



object SemanticGroupAnnotation {

    val conf: Config = {
          val clusterFile  = new File("application.conf")
          val explicitFile = new File(sys.props.getOrElse("config.file", "conf/application.conf"))
          
          val targetFile = 

          if (clusterFile.exists()) clusterFile

          else if (explicitFile.exists()) explicitFile

          else {
              val directPath = s"${System.getProperty("user.dir")}/conf/application.conf"
              if (new File(directPath).exists()) new File(directPath)
              else new File(s"${System.getProperty("user.dir")}/../conf/application.conf")
            }

          if (targetFile.exists())
              ConfigFactory.systemProperties().withFallback(ConfigFactory.parseFile(targetFile)).resolve()
          else 
              ConfigFactory.load()
    }



  val parallelism: Int = Try(conf.getInt("query-tuning.parallelism")).getOrElse(8)

  @volatile var loadingTimeSecs:    Double = 0.0
  @volatile var annotationTimeSecs: Double = 0.0
  @volatile var writingTimeSecs:    Double = 0.0

  @volatile private[annotationModule] var propsFuture: scala.concurrent.Future[scala.collection.Map[Long, String]] = null
  @volatile private[annotationModule] var relPropsFuture: scala.concurrent.Future[scala.collection.Map[Long, String]] = null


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
      
        val ioPool = java.util.concurrent.Executors.newFixedThreadPool(math.max(parallelism * 3, 60))
        implicit val ioCtx = scala.concurrent.ExecutionContext.fromExecutorService(ioPool)
        import scala.concurrent.duration._


    val metaSession = driver.session(SessionConfig.forDatabase(dbName))
    val nodeLabels: List[String] = {
        val fast = Try(metaSession.run("CALL db.labels() YIELD label RETURN label")
                .list().asScala
                .map(_.get("label").asString())
                .filterNot(l => l.startsWith("_"))
                .toList
        )
        val slow = fast.orElse(Try( metaSession.run(
                "MATCH (n) WITH labels(n) AS ls UNWIND ls AS l " +
                "WITH l WHERE NOT l STARTS WITH '_' RETURN DISTINCT l AS label")
                .list().asScala.map(_.get("label").asString()).toList
        ))
        slow.getOrElse(throw new RuntimeException(
                "[FATAL] Cannot discover node labels from Neo4j — " +
                "check connectivity and that the database contains data."))
    }

    val relTypes: List[String] = {
          val fast = Try(metaSession.run(
              "CALL db.relationshipTypes() YIELD relationshipType RETURN relationshipType")
              .list().asScala
              .map(_.get("relationshipType").asString())
              .filterNot(_.startsWith("_"))
              .toList
          )
          val slow = fast.orElse(Try(metaSession.run(
              "MATCH ()-[r]->() WITH type(r) AS t " +
              "WHERE NOT t STARTS WITH '_' RETURN DISTINCT t AS relationshipType")
              .list().asScala.map(_.get("relationshipType").asString()).toList
          ))
          slow.getOrElse(throw new RuntimeException(
              "[FATAL] Cannot discover relationship types from Neo4j — " +
              "check connectivity and that the database contains data."))
    }

    metaSession.close()
    println(s" [step-1a] ${nodeLabels.size} labels: ${nodeLabels.mkString(",")} | ${relTypes.size} rel-types")



    propsFuture = Future {val labelFutures = nodeLabels.map { label => Future {

              val t0 = System.currentTimeMillis()
              val session = driver.session(SessionConfig.forDatabase(dbName))
              val buf = mutable.ArrayBuffer[(Long, String)]()

              blocking {
                  val res = session.run(s"MATCH (n:$label) WHERE NOT n:_GroupMeta RETURN id(n) AS id, properties(n) AS props")
                  while (res.hasNext) {
                        val r = res.next()
                        val m = r.get("props").asMap().asScala.filter(_._2 != null).map { case (k, v) => k -> v.toString }.toMap
                        buf += ((r.get("id").asLong(), ujson.write(m)))
                  }
              }
              session.close()
              println(f" [props-bg] $label%20s: ${buf.size}%8d nodes in ${(System.currentTimeMillis()-t0)/1000.0}%.1fs")
              
              buf.toSeq
            }
          }

          val all = Await.result(Future.sequence(labelFutures), 20.minutes).flatten
          println(s" [props-bg] ALL LABELS DONE — ${all.size} nodes")

          scala.collection.immutable.Map(all: _*)
    }

    val nodesFuture: Future[Seq[(Long, String)]] = Future {val lf = nodeLabels.map { label => Future {

              val session = driver.session(SessionConfig.forDatabase(dbName))
              val buf = mutable.ArrayBuffer[(Long, String)]()

              blocking {
                  val res = session.run(s"MATCH (n:$label) WHERE NOT n:_GroupMeta RETURN id(n) AS id")
                  while (res.hasNext) 
                        buf += ((res.next().get("id").asLong(), label))
              }

              session.close()
              buf.toSeq
          }
        }
        Await.result(Future.sequence(lf), 10.minutes).flatten
    }

    val emptyProps = "{}"
    relPropsFuture = Future {val tf = relTypes.map { rel_Type => Future {

              val t0 = System.currentTimeMillis()
              val session = driver.session(SessionConfig.forDatabase(dbName))
              val buf = mutable.ArrayBuffer[(Long, String)]()
              
              blocking {
                    val res = session.run( s"MATCH ()-[r:$rel_Type]->() RETURN id(r) AS id, properties(r) AS props")
                    while (res.hasNext) {
                          val row = res.next()
                          val m   = row.get("props").asMap().asScala.filter(_._2 != null).map { case (k, v) => k -> v.toString }.toMap
                          val pj  = if (m.isEmpty) emptyProps else ujson.write(m)
                          
                          buf += ((row.get("id").asLong(), pj))
                    }
              }
              session.close()
              println(f" [rel-props-bg] $rel_Type%30s: ${buf.size}%8d rels in ${(System.currentTimeMillis()-t0)/1000.0}%.1fs")
              buf.toSeq
          }
        }
        val all = Await.result(Future.sequence(tf), 20.minutes).flatten
        println(s" [rel-props-bg] ALL TYPES DONE — ${all.size} rels")
        scala.collection.immutable.Map(all: _*)
    }

    val relsFuture: Future[Seq[(Long, Long, Long, String)]] = Future { val tf = relTypes.map { rel_Type =>Future {

                  val t0 = System.currentTimeMillis()
                  val session = driver.session(SessionConfig.forDatabase(dbName))
                  val buf = mutable.ArrayBuffer[(Long, Long, Long, String)]()

                  blocking {
                    val res = session.run(s"MATCH (s)-[r:$rel_Type]->(d) WHERE NOT s:_GroupMeta " + s"RETURN id(r) AS rid, id(s) AS sid, id(d) AS did")
                    while (res.hasNext) {
                          val r = res.next()
                          buf += ((r.get("rid").asLong(), r.get("sid").asLong(), r.get("did").asLong(), rel_Type))
                    }
                  }
                  session.close()
                  println(f" [stream-B] $rel_Type%30s: ${buf.size}%8d rels in ${(System.currentTimeMillis()-t0)/1000.0}%.1fs")
                  
                  buf.toSeq
            }
          }
          Await.result(Future.sequence(tf), 10.minutes).flatten
    }

    val tStruct   = System.currentTimeMillis()
    val nodesData = Await.result(nodesFuture, 10.minutes)
    val relsData  = Await.result(relsFuture,  10.minutes)

    println(f" [stream-A] driver: ${nodesData.size} nodes (id+label) in ${(System.currentTimeMillis()-tStruct)/1000.0}%.1fs")
    println(f" [stream-B] driver: ${relsData.size}  rels  (id+src+dst+type) in ${(System.currentTimeMillis()-tStruct)/1000.0}%.1fs")

   
   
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


  def computeAnnotations(
        spark:       SparkSession,
        constraints: Vector[ConstraintObj],
        graph:       SparkGraph

  ): (DataFrame, DataFrame) = {

        val tAnnotationStart = System.currentTimeMillis()
        import spark.implicits._

        spark.conf.set("spark.sql.adaptive.enabled",                    "true")
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled",           "true")
        spark.conf.set("spark.sql.adaptive.localShuffleReader.enabled", "true")

        val nodeCount = graph.nodesDf.count()
        val numParts = math.max(parallelism, (nodeCount / 500000L).toInt)
        spark.conf.set("spark.sql.shuffle.partitions", numParts.toString)
        println(s" [AQE] adaptive shuffle partitions = $numParts  (nodeCount=$nodeCount)")


        val checkpointThreshold = 10000000L
        val useCheckpoint = nodeCount > checkpointThreshold
        if (useCheckpoint) {
              val cpDir = Try(conf.getString("paths.checkpointDir")).getOrElse("/tmp/spark-checkpoint-annotation")
              spark.sparkContext.setCheckpointDir(cpDir)
              println(s" [checkpoint] Enabled at $cpDir (nodeCount=$nodeCount > $checkpointThreshold)")
        }

    val constraintsWithSig: Vector[(ConstraintObj, Side, String)] = constraints.map { c =>
          val combined = combinedSide(c)
          (c, combined, lhsSignature(combined))   

      }.filter(_._3.nonEmpty)

  
    val GROUP_CAP = Try(conf.getLong("annotation.maxGroupSize")).getOrElse {
          val targetGroups = Try(conf.getInt("annotation.targetGroups")).getOrElse(10)
          (nodeCount.toDouble / math.max(targetGroups - 2, 5)).toLong
    }
    val anchorLabels = constraintsWithSig.map { case (_, combined, _) =>hubNode(combined).label}.distinct

    println("=" * 70)
    println(s" [STEP 3] GGD-COMPLIANT SINGLE-PASS BROADCAST-JOIN (LHS ∪ RHS combined)")
    println(s" ${constraintsWithSig.size} constraints → 1 Spark job | numParts=$numParts | CAP=$GROUP_CAP")
    println("=" * 70)


    val allAnchorNodes = graph.nodesDf.filter($"label".isin(anchorLabels: _*)).select($"node_ID".as("anchorId"), $"label".as("anchorLabel"))
    val anchFwd = allAnchorNodes.alias("anchFwd")
    val relsFwd = graph.relationsData.alias("relsFwd")
    val nbFwd   = graph.nodesDf.select($"node_ID".as("nbId"), $"label".as("nbLabel")).alias("nbFwd")


    val fwdAll = anchFwd
        .join(relsFwd, col("anchFwd.anchorId") === col("relsFwd.src_ID"))
        .join(nbFwd,   col("relsFwd.dst_ID")   === col("nbFwd.nbId"))

        .select(
              col("anchFwd.anchorLabel"),
              col("anchFwd.anchorId"),
              col("relsFwd.dst_ID").as("neighborId"),
              col("nbFwd.nbLabel").as("neighborLabel"),
              col("relsFwd.rel_Type").as("edgeKey")
        )


    val anchRev = allAnchorNodes.alias("anchRev")
    val relsRev = graph.relationsData.alias("relsRev")
    val nbRev   = graph.nodesDf.select($"node_ID".as("nbId"), $"label".as("nbLabel")).alias("nbRev")

    val revAll = anchRev
        .join(relsRev, col("anchRev.anchorId") === col("relsRev.dst_ID"))
        .join(nbRev,   col("relsRev.src_ID")   === col("nbRev.nbId"))

        .select(
            col("anchRev.anchorLabel"),
            col("anchRev.anchorId"),
            col("relsRev.src_ID").as("neighborId"),
            col("nbRev.nbLabel").as("neighborLabel"),
            col("relsRev.rel_Type").as("edgeKey")
        )

    val unifiedIndex = fwdAll.union(revAll).distinct()
        .repartition(numParts, col("anchorId"))   
        .cache()

    unifiedIndex.count()
    if (useCheckpoint) { unifiedIndex.checkpoint(); unifiedIndex.count() }
    println(s" [cache] Unified anchor-neighbour index ready (${anchorLabels.size} hub labels, 1 job)")

    
    
    val requirementsRows: Seq[(String, String, String, String, Int)] = constraintsWithSig.flatMap { case (_, combined, sig) =>
        val sigKey      = s"g_${hash(sig)}"          
        val v2l         = combined.nodes.map(n => n.varName -> n.label).toMap
        val hub         = hubNode(combined)            
        val anchorLabel = hub.label
        val anchorVar   = hub.varName
        val edgeReqs = combined.edges.collect {case e if e.src == anchorVar || e.dst == anchorVar =>

       val reqLabel =
            if (e.src == anchorVar) v2l.getOrElse(e.dst, "")
            else v2l.getOrElse(e.src, "")
                
            (e.label, reqLabel)

        }.distinct


        if (edgeReqs.isEmpty) Seq.empty
        else edgeReqs.map {case (edgeKey, reqLabel) => (sigKey, anchorLabel, reqLabel, edgeKey, edgeReqs.size)}
    }

    println(s"  [requirements] ${requirementsRows.size} rows from ${constraintsWithSig.size} constraints (LHS ∪ RHS) — broadcasting")


    val reqDf = broadcast(spark.createDataFrame(requirementsRows.map { case (a, b, c, d, e) => org.apache.spark.sql.Row(a, b, c, d, e)}.asJava, new org.apache.spark.sql.types.StructType()
        .add("sigKey",      org.apache.spark.sql.types.StringType)
        .add("anchorLabel", org.apache.spark.sql.types.StringType)
        .add("reqLabel",    org.apache.spark.sql.types.StringType)
        .add("edgeKey",     org.apache.spark.sql.types.StringType)
        .add("numRequired", org.apache.spark.sql.types.IntegerType))
    )

    val anchorMatchesDf = unifiedIndex
      .join(reqDf,
            unifiedIndex("anchorLabel") === reqDf("anchorLabel") &&
            unifiedIndex("neighborLabel") === reqDf("reqLabel") &&
            unifiedIndex("edgeKey") === reqDf("edgeKey"))

      .groupBy(unifiedIndex("anchorId"), $"sigKey", $"numRequired")
      .agg(countDistinct(concat(unifiedIndex("edgeKey"), lit("_"), unifiedIndex("neighborLabel"))).as("satisfied"))
      .filter($"satisfied" === $"numRequired")
      .select($"anchorId".as("matchedNodeId"), $"sigKey".as("patternGroup"))



    val noEdgeConstraints = constraintsWithSig.filter { case (_, combined, _) => combined.edges.isEmpty}
    val noEdgeDf: Option[DataFrame] = 
    if (noEdgeConstraints.nonEmpty) {

          val rows = noEdgeConstraints.map { case (_, combined, sig) =>org.apache.spark.sql.Row(s"g_${hash(sig)}", hubNode(combined).label)}.asJava
          val schema = new org.apache.spark.sql.types.StructType()
                .add("sigKey",    org.apache.spark.sql.types.StringType)
                .add("anchorLbl", org.apache.spark.sql.types.StringType)

          val noEdgeReqDf = broadcast(spark.createDataFrame(rows, schema))
          Some(graph.nodesDf.join(noEdgeReqDf, $"label" === $"anchorLbl").select($"node_ID".as("matchedNodeId"), $"sigKey".as("patternGroup")))

    }else None




    val priorDfs = Seq(Some(anchorMatchesDf), noEdgeDf).flatten
    val anchorOnlyDf = markAnchorRowsAsTheirOwnInstance(priorDfs.reduce(_ union _)).distinct().cache()
    val anchorOnlyCount = anchorOnlyDf.count()
    val anchorUniqueNodeCount = anchorOnlyDf.select("matchedNodeId").distinct().count()
    println(s"  [coverage] $anchorUniqueNodeCount unique anchor nodes out of $nodeCount total nodes")

   
    val reqForNeighborJoin = broadcast(spark.createDataFrame(requirementsRows.map { case (a, b, c, d, _) => org.apache.spark.sql.Row(a, b, c, d)}.asJava, new org.apache.spark.sql.types.StructType()
        .add("nSigKey",      org.apache.spark.sql.types.StringType)
        .add("nAnchorLabel", org.apache.spark.sql.types.StringType)
        .add("nReqLabel",    org.apache.spark.sql.types.StringType)
        .add("nEdgeKey",     org.apache.spark.sql.types.StringType)
    ).distinct())

    val qualifyingPairs = unifiedIndex
        .join(reqForNeighborJoin,
              unifiedIndex("anchorLabel")   === reqForNeighborJoin("nAnchorLabel") &&
              unifiedIndex("neighborLabel") === reqForNeighborJoin("nReqLabel")    &&
              unifiedIndex("edgeKey")       === reqForNeighborJoin("nEdgeKey"))
        .select(
              unifiedIndex("anchorId"),
              reqForNeighborJoin("nSigKey").as("qSigKey"),
              unifiedIndex("neighborId")
        ).distinct().cache()

    val qualifyingPairsCount = qualifyingPairs.count()
    println(s"  [neighbours] $qualifyingPairsCount candidate (anchor, neighbour) pairs checked against matched instances")

    


    val neighborMatchesDf: DataFrame = attachAnchorIdToNeighbourRows(qualifyingPairs, anchorOnlyDf)

    val neighborCount = neighborMatchesDf.count()
    val matchesDf = combineAnchorAndNeighbourMatches(anchorOnlyDf, neighborMatchesDf).localCheckpoint()

    val totalMatches = matchesDf.count()
    println(s"  [matchesDf] $totalMatches total (node_ID, group) pairs — STEPS 4-6 will run on this set")


    val groupSizeMap: Map[String, Long] = matchesDf
        .groupBy("patternGroup").count()
        .collect().map(r => r.getString(0) -> r.getLong(1)).toMap


    val sharedPairsDf = matchesDf.alias("a")
        .join(matchesDf.alias("b"),
            col("a.matchedNodeId") === col("b.matchedNodeId") &&
            col("a.patternGroup")  <   col("b.patternGroup"))
        .select(col("a.patternGroup").as("groupA"), col("b.patternGroup").as("groupB"))

        .distinct()


    def mkSizeDf(colA: String, colB: String) = broadcast(spark.createDataFrame(groupSizeMap.map { case (k, v) => org.apache.spark.sql.Row(k, v) }.toList.asJava, new org.apache.spark.sql.types.StructType()
          .add(colA, org.apache.spark.sql.types.StringType)
          .add(colB, org.apache.spark.sql.types.LongType)
    ))

    val sharedWithSizes: Array[(String, String, Long)] = sharedPairsDf
        .join(mkSizeDf("gkA", "szA"), col("groupA") === col("gkA"))
        .join(mkSizeDf("gkB", "szB"), col("groupB") === col("gkB"))
        .select(col("groupA"), col("groupB"), (col("szA") + col("szB")).as("combinedSize"))
        .collect().map(r => (r.getString(0), r.getString(1), r.getLong(2)))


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
                              binRoot = rG   
                      }
                }
          }
          println(s"  [4b] ${subCapRoots.size} sub-CAP groups → ${subCapRoots.size - forceMergeCount} after bin-packing")
    
    }else {
          println(s"  [4b] ${subCapRoots.size} sub-CAP groups — nothing to pack")
    }

    val mergeMap: Map[String, String] = groupSizeMap.keys.map(g => g -> ufFind(g)).toMap
    println(s"  [merge] ${groupSizeMap.size} patternGroups → ${mergeMap.values.toSet.size} merged groups | ${semRelPairs.size} SEMANTIC_RELATED_TO pairs")

    
    val mergeMapBc = spark.sparkContext.broadcast(mergeMap)
    val applyMerge = org.apache.spark.sql.functions.udf((g: String) => mergeMapBc.value.getOrElse(g, g))

    val preFinalDf = choosePerNodeGroupAndInstance(
          matchesDf.withColumn("mergedGroup", applyMerge($"patternGroup"))
    ).cache()

    val dedupCount = preFinalDf.count()
    println(s"  [dedup] $dedupCount unique nodes assigned to a merged group")
    println("[STEP 6] SHARD — splitting groups that exceed CAP (post-dedup counts)")

    val rawActualSizeMap: Map[String, Long] = preFinalDf.groupBy("mergedGroup").count().collect().map(r => r.getString(0) -> r.getLong(1)).toMap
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


    val (preFinalDfS, actualSizeMap): (DataFrame, Map[String, Long]) =
      if (postPackMerge6b.isEmpty) {
              (preFinalDf, rawActualSizeMap)
      } else {
              val packBc  = spark.sparkContext.broadcast(postPackMerge6b.toMap)
              val packUdf = org.apache.spark.sql.functions.udf((g: String) => packBc.value.getOrElse(g, g))
              val packed  = preFinalDf.withColumn("mergedGroup", packUdf($"mergedGroup")).cache()
              packed.count()

              val sz = packed.groupBy("mergedGroup").count().collect().map(r => r.getString(0) -> r.getLong(1)).toMap
              (packed, sz)
      }

    println()
    println("=" * 70)
    println("MERGED GROUP SIZES (actual post-dedup counts, pre-shard)")
    println("=" * 70)
    println(" %-55s | %10s".format("GROUP KEY", "NODE COUNT"))
    println("-" * 70)
    actualSizeMap.toSeq.sortBy(-_._2).foreach { case (g, sz) => println("  %-55s | %10d".format(g, sz))}
    println(" %-55s | %10d".format("TOTAL", actualSizeMap.values.sum))
    println("=" * 70)
    println()


    val totalRawEdgesForGroupWeight = graph.relationsData.count()
    val groupEdgeAlpha = if (totalRawEdgesForGroupWeight > 0) nodeCount.toDouble / totalRawEdgesForGroupWeight.toDouble else 1.0
    val WEIGHT_CAP: Long = (3.0 * GROUP_CAP).toLong
    println(f"  [shard-fix] groupEdgeAlpha=$groupEdgeAlpha%.6f (totalNodes=$nodeCount, totalEdges=$totalRawEdgesForGroupWeight) WEIGHT_CAP=$WEIGHT_CAP (GROUP_CAP=$GROUP_CAP)")

    val nodeDegreeMap: Map[Long, Long] = {
          val fwd = graph.relationsData.select(col("src_ID").cast("long").as("node_ID"))
          val rev = graph.relationsData.select(col("dst_ID").cast("long").as("node_ID"))
          fwd.union(rev).groupBy("node_ID").agg(count(lit(1)).as("deg"))
                .as[(Long, Long)].collect().toMap
    }
    def nodeWeight(n: Long): Long = 1L + (groupEdgeAlpha * nodeDegreeMap.getOrElse(n, 0L)).toLong

    val nodeMergedGroup: Map[Long, String] = preFinalDfS.select("node_ID", "mergedGroup")
          .as[(Long, String)].collect().toMap

    val groupWeightMap: Map[String, Long] = nodeMergedGroup
          .groupBy { case (_, g) => g }
          .map { case (g, rows) => g -> rows.keys.map(nodeWeight).sum }

    val oversizedGroups: Set[String] = groupWeightMap.filter(_._2 > WEIGHT_CAP).keySet
    println(s"  [shard-fix] ${oversizedGroups.size} groups oversized by edge-aware weight " +
          s"(vs ${actualSizeMap.count(_._2 > GROUP_CAP)} that were oversized by node count alone)")

    val shardUfParent = scala.collection.mutable.Map[Long, Long]()
    def shardUfFind(x: Long): Long = {
          if (!shardUfParent.contains(x)) shardUfParent(x) = x
          if (shardUfParent(x) != x) shardUfParent(x) = shardUfFind(shardUfParent(x))
          shardUfParent(x)
    }
    val shardSizes = scala.collection.mutable.Map[Long, Long]()
    nodeMergedGroup.foreach { case (n, g) =>
          if (oversizedGroups.contains(g)) { shardUfParent(n) = n; shardSizes(n) = nodeWeight(n) }
    }

    if (oversizedGroups.nonEmpty) {
          val lhsEdgeKeys: Set[String]  = constraints.flatMap(_.lhs.edges.map(_.label)).toSet
          val requiredEdgeKeys: Set[String] = requirementsRows.map(_._4).toSet
          val rhsOnlyEdgeKeys: Set[String]  = requiredEdgeKeys -- lhsEdgeKeys

          val oversizedGroupsBc = spark.sparkContext.broadcast(oversizedGroups)
          val isOversizedUdf = org.apache.spark.sql.functions.udf((g: String) => oversizedGroupsBc.value.contains(g))
          val oversizedNodeGroupDf = preFinalDfS.select($"node_ID", $"mergedGroup").filter(isOversizedUdf($"mergedGroup"))
          val coShardBase = unifiedIndex
                .select($"edgeKey", $"anchorId", $"neighborId")
                .join(oversizedNodeGroupDf.withColumnRenamed("node_ID", "anchorId").withColumnRenamed("mergedGroup", "gA"), Seq("anchorId"))
                .join(oversizedNodeGroupDf.withColumnRenamed("node_ID", "neighborId").withColumnRenamed("mergedGroup", "gB"), Seq("neighborId"))
                .filter($"gA" === $"gB")
                .select($"edgeKey", $"anchorId", $"neighborId")
                .distinct()
                .cache()

          val lhsEdgeKeysBc = spark.sparkContext.broadcast(lhsEdgeKeys)
          val rhsOnlyEdgeKeysBc = spark.sparkContext.broadcast(rhsOnlyEdgeKeys)
          val isLhsEdgeUdf = org.apache.spark.sql.functions.udf((e: String) => lhsEdgeKeysBc.value.contains(e))
          val isRhsOnlyEdgeUdf = org.apache.spark.sql.functions.udf((e: String) => rhsOnlyEdgeKeysBc.value.contains(e))

          val coShardPairsLhs: Array[(Long, Long)] = coShardBase.filter(isLhsEdgeUdf($"edgeKey"))
                .select($"anchorId", $"neighborId").as[(Long, Long)].collect()
          val coShardPairsRhs: Array[(Long, Long)] = coShardBase.filter(isRhsOnlyEdgeUdf($"edgeKey"))
                .select($"anchorId", $"neighborId").as[(Long, Long)].collect()

          println(s"  [shard-fix] ${coShardPairsLhs.length} LHS-precondition pairs (priority) + " +
                s"${coShardPairsRhs.length} RHS-only pairs found to co-shard")

          for ((a, b) <- coShardPairsLhs ++ coShardPairsRhs) {
                val ra = shardUfFind(a); val rb = shardUfFind(b)
                if (ra != rb) {
                      val sa = shardSizes.getOrElse(ra, nodeWeight(ra)); val sb = shardSizes.getOrElse(rb, nodeWeight(rb))
                      if (sa + sb <= WEIGHT_CAP) {
                            shardUfParent(ra) = rb
                            shardSizes(rb) = sa + sb
                            shardSizes.remove(ra)
                      }
                }
          }

          val componentsByGroup: Map[String, Seq[(Long, Long)]] = nodeMergedGroup.toSeq
                .filter { case (_, g) => oversizedGroups.contains(g) }
                .map { case (n, g) => (g, shardUfFind(n)) }
                .distinct
                .groupBy(_._1)
                .map { case (g, rows) => g -> rows.map { case (_, root) => (root, shardSizes.getOrElse(root, nodeWeight(root))) } }

          val packMap = scala.collection.mutable.Map[Long, Long]()
          componentsByGroup.values.foreach { comps =>
                val sorted = comps.sortBy(_._2)
                if (sorted.size >= 2) {
                      var binRoot = sorted.head._1
                      var binSize = sorted.head._2
                      for ((root, sz) <- sorted.tail) {
                            if (binSize + sz <= WEIGHT_CAP) { packMap(root) = binRoot; binSize += sz }
                            else { binRoot = root; binSize = sz }
                      }
                }
          }

          shardUfParent.keys.toSeq.foreach { n =>
                val r = shardUfFind(n)
                shardUfParent(n) = packMap.getOrElse(r, r)
          }
    }

    val shardKeyBc = spark.sparkContext.broadcast(
          nodeMergedGroup.map { case (n, g) => n -> (if (oversizedGroups.contains(g)) shardUfFind(n).toString else "0") }
    )
    val shardKeyUdf = org.apache.spark.sql.functions.udf((n: Long) => shardKeyBc.value.getOrElse(n, "0"))

    val finalMatchesDf = preFinalDfS
          .withColumn("shardKey", shardKeyUdf($"node_ID"))
          .withColumn("finalGroup", concat($"mergedGroup", lit("_"), $"shardKey"))
          .select("node_ID", "finalGroup")
          .cache()

    val totalPairs     = finalMatchesDf.count()
    val numFinalGroups = finalMatchesDf.select("finalGroup").distinct().count()
    println(s" [shard] $numFinalGroups final groups | $totalPairs unique nodes (all ≤ CAP)")

    val semRelSchema = new org.apache.spark.sql.types.StructType()
          .add("groupA", org.apache.spark.sql.types.StringType)
          .add("groupB", org.apache.spark.sql.types.StringType)
          .add("rel_Type", org.apache.spark.sql.types.StringType)

    val patternGroupRootToFinalGroups = mapPatternGroupRootsToTheirFinalGroups(matchesDf, finalMatchesDf, mergeMap)

    val expandedPairs: Seq[(String, String)] = semRelPairs.flatMap { case (rA, rB) =>
          val fa = patternGroupRootToFinalGroups.getOrElse(rA, Seq.empty)
          val fb = patternGroupRootToFinalGroups.getOrElse(rB, Seq.empty)

          for (a <- fa; b <- fb if a != b) yield
              if (a < b) (a, b)
              else (b, a)

    }.distinct.toSeq

    val allPairs = expandedPairs.distinct
    println(s" [SemRel] ${allPairs.size} total semantic pairs written to annotated_group_relations.parquet")

    val semanticRelationsDf =
      if (allPairs.nonEmpty)
            spark.createDataFrame(allPairs.map { case (a, b) => org.apache.spark.sql.Row(a, b, "SEMANTIC_RELATED_TO") }.asJava, semRelSchema)
      
      else
            spark.createDataFrame(Seq.empty[org.apache.spark.sql.Row].asJava, semRelSchema)


    val labelToRawSig: Map[String, String] = requirementsRows.groupBy(_._2).map { case (lbl, rows) => 
          val bestSig = rows.groupBy(_._1).mapValues(_.size).maxBy(_._2)._1
          lbl -> bestSig
    }
    val labelFallbackMap: Map[String, String] = labelToRawSig.map { case (lbl, rawSig) =>
          val step4Root = mergeMapBc.value.getOrElse(rawSig, rawSig)
          lbl -> postPackMerge6b.getOrElse(step4Root, step4Root)
    }
    val finalSizeMap: Map[String, Long] = finalMatchesDf
          .groupBy("finalGroup").count()
          .collect().map(r => r.getString(0) -> r.getLong(1)).toMap

    val smallestFinalGroup =
      if (finalSizeMap.isEmpty) {
            println(" [WARN] No GGD produced any matched semantic group — falling back to a single ungrouped bucket for every node.")
            "g_nogroup_0"
            
      } else finalSizeMap.minBy(_._2)._1

    val resolvedLabelFallback: Map[String, String] = {
          val mergedToFinal: Map[String, String] =finalSizeMap.keys.map(fg => fg.replaceAll("_\\d+$", "") -> fg).toMap
          labelFallbackMap.map { case (lbl, mergedGrp) => lbl -> mergedToFinal.getOrElse(mergedGrp, mergedGrp)}
    }

    println()
    println("=" * 70)
    println("LABEL FALLBACK MAP (unmatched nodes → group, no orphan bucket)")
    println("=" * 70)
    resolvedLabelFallback.toSeq.sortBy(_._1).foreach { case (lbl, grp) =>println("  %-20s → %s".format(lbl, grp))}
    println("  %-20s → %s (smallest group)".format("(other)", smallestFinalGroup))
    println("=" * 70)
    println()



    val tNbFallback = System.currentTimeMillis()
    val unmatchedNodesDf = graph.nodesDf
          .select($"node_ID", $"label")
          .join(finalMatchesDf.select($"node_ID".as("_mId")),
                col("node_ID") === col("_mId"), "left_anti")
          .cache()
    val unmatchedCount = unmatchedNodesDf.count()

    val finalWeightMap: Map[String, Long] = finalMatchesDf.select("node_ID", "finalGroup")
          .as[(Long, String)].collect()
          .groupBy(_._2).map { case (g, rows) => g -> rows.map { case (n, _) => nodeWeight(n) }.sum }

    val neighborFallbackDf: DataFrame =
    if (unmatchedCount == 0L) {spark.createDataFrame(Seq.empty[org.apache.spark.sql.Row].asJava, new org.apache.spark.sql.types.StructType()
        .add("nfNodeId",              org.apache.spark.sql.types.LongType)
        .add("neighborFallbackGroup", org.apache.spark.sql.types.StringType))

    }else {

        val fwdEdges = unmatchedNodesDf.select($"node_ID")
            .join(graph.relationsData.select($"src_ID", $"dst_ID"), col("node_ID") === col("src_ID"), "inner")
            .select(col("node_ID"), col("dst_ID").as("neighborId"))

        val revEdges = unmatchedNodesDf.select($"node_ID")
            .join(graph.relationsData.select($"src_ID", $"dst_ID"), col("node_ID") === col("dst_ID"), "inner")
            .select(col("node_ID"), col("src_ID").as("neighborId"))

        val unmatchedNeighborCountDf = fwdEdges.union(revEdges)
            .join(finalMatchesDf.select($"node_ID".as("nId"), $"finalGroup"), col("neighborId") === col("nId"), "inner")
            .groupBy(col("node_ID"), $"finalGroup")
            .agg(count(lit(1)).as("connCount"))

        val topCandidatesDf = unmatchedNeighborCountDf
            .withColumn("rnk", org.apache.spark.sql.functions.row_number()
                  .over(org.apache.spark.sql.expressions.Window.partitionBy("node_ID").orderBy(col("connCount").desc)))
            .filter($"rnk" <= 5)
            .select($"node_ID", $"finalGroup", $"connCount")

        val candidatesLocal: Array[(Long, String, Long)] = topCandidatesDf.collect()
              .map(r => (r.getLong(0), r.getString(1), r.getLong(2)))

        val byNode: Seq[(Long, Seq[(String, Long)])] = candidatesLocal
              .groupBy(_._1).toSeq
              .map { case (n, rows) => n -> rows.map(r => (r._2, r._3)).sortBy(-_._2).toSeq }
              .sortBy { case (_, cands) => -cands.head._2 }

        val groupRunningSize = scala.collection.mutable.HashMap[String, Long]()
        groupRunningSize ++= finalWeightMap

        val assigned = new Array[(Long, String)](byNode.size)
        val overflowBins = scala.collection.mutable.HashMap[String, (String, Long)]()
        var overflowCounter = 0
        var i = 0
        for ((nodeId, cands) <- byNode) {
              val w = nodeWeight(nodeId)
              val fit = cands.find { case (g, _) => groupRunningSize.getOrElse(g, 0L) < WEIGHT_CAP }
              fit match {
                    case Some((g, _)) =>
                          assigned(i) = (nodeId, g)
                          groupRunningSize(g) = groupRunningSize.getOrElse(g, 0L) + w
                    case None =>
                          val seed = cands.head._1
                          val (binId, binSize) = overflowBins.getOrElse(seed, { overflowCounter += 1; (s"${seed}_ovf$overflowCounter", 0L) })
                          if (binSize < WEIGHT_CAP) {
                                assigned(i) = (nodeId, binId)
                                overflowBins(seed) = (binId, binSize + w)
                          } else {
                                overflowCounter += 1
                                val newBinId = s"${seed}_ovf$overflowCounter"
                                assigned(i) = (nodeId, newBinId)
                                overflowBins(seed) = (newBinId, w)
                          }
              }
              i += 1
        }

        println(s"  [neighbour-fallback cap] ${byNode.size} unmatched-with-neighbours nodes assigned, " +
              s"${overflowBins.size} overflow buckets opened (weight cap=$WEIGHT_CAP)")

        val assignedRows = assigned.map { case (n, g) => org.apache.spark.sql.Row(n, g) }.toSeq.asJava
        spark.createDataFrame(assignedRows, new org.apache.spark.sql.types.StructType()
              .add("nfNodeId",              org.apache.spark.sql.types.LongType)
              .add("neighborFallbackGroup", org.apache.spark.sql.types.StringType))
              .cache()
    }



    val neighborFallbackCount = neighborFallbackDf.count()
    println(f" [neighbor-fallback] $neighborFallbackCount nodes assigned via most-connected neighbor " + f"in ${(System.currentTimeMillis() - tNbFallback) / 1000.0}%.1fs")

    val tLbFallback = System.currentTimeMillis()
    val labelFallbackDf: DataFrame = {
          val trulyIsolatedDf = unmatchedNodesDf
                .join(neighborFallbackDf.select($"nfNodeId"), col("node_ID") === col("nfNodeId"), "left_anti")
          val isolatedCount = trulyIsolatedDf.count()

          if (isolatedCount == 0L) {
                spark.createDataFrame(Seq.empty[org.apache.spark.sql.Row].asJava, new org.apache.spark.sql.types.StructType()
                      .add("lfNodeId",           org.apache.spark.sql.types.LongType)
                      .add("labelFallbackGroup", org.apache.spark.sql.types.StringType))
          } else {
                val postNeighbourFallbackSizeMap: Map[String, Long] = {
                      val nfWeights = neighborFallbackDf.select($"nfNodeId", $"neighborFallbackGroup")
                            .as[(Long, String)].collect()
                            .groupBy(_._2).map { case (g, rows) => g -> rows.map { case (n, _) => nodeWeight(n) }.sum }
                      val merged = scala.collection.mutable.HashMap[String, Long]()
                      merged ++= finalWeightMap
                      nfWeights.foreach { case (g, w) => merged(g) = merged.getOrElse(g, 0L) + w }
                      merged.toMap
                }

                val isolatedLocal: Array[(Long, String)] = trulyIsolatedDf.select($"node_ID", $"label")
                      .collect().map(r => (r.getLong(0), r.getString(1)))

                val groupRunningSize = scala.collection.mutable.HashMap[String, Long]()
                groupRunningSize ++= postNeighbourFallbackSizeMap

                val assigned = new Array[(Long, String)](isolatedLocal.length)
                val overflowBins = scala.collection.mutable.HashMap[String, (String, Long)]()
                var overflowCounter = 0
                var i = 0
                for ((nodeId, lbl) <- isolatedLocal) {
                      val base = resolvedLabelFallback.getOrElse(lbl, smallestFinalGroup)
                      val w = nodeWeight(nodeId)
                      if (groupRunningSize.getOrElse(base, 0L) < WEIGHT_CAP) {
                            assigned(i) = (nodeId, base)
                            groupRunningSize(base) = groupRunningSize.getOrElse(base, 0L) + w
                      } else {
                            val (binId, binSize) = overflowBins.getOrElse(base, { overflowCounter += 1; (s"${base}_lovf$overflowCounter", 0L) })
                            if (binSize < WEIGHT_CAP) {
                                  assigned(i) = (nodeId, binId)
                                  overflowBins(base) = (binId, binSize + w)
                            } else {
                                  overflowCounter += 1
                                  val newBinId = s"${base}_lovf$overflowCounter"
                                  assigned(i) = (nodeId, newBinId)
                                  overflowBins(base) = (newBinId, w)
                            }
                      }
                      i += 1
                }

                println(s"  [label-fallback cap] ${isolatedLocal.length} truly-isolated nodes assigned, " +
                      s"${overflowBins.size} overflow buckets opened (weight cap=$WEIGHT_CAP)")

                val assignedRows = assigned.map { case (n, g) => org.apache.spark.sql.Row(n, g) }.toSeq.asJava
                spark.createDataFrame(assignedRows, new org.apache.spark.sql.types.StructType()
                      .add("lfNodeId",           org.apache.spark.sql.types.LongType)
                      .add("labelFallbackGroup", org.apache.spark.sql.types.StringType))
                      .cache()
          }
    }
    val labelFallbackCount = labelFallbackDf.count()
    println(f" [label-fallback] $labelFallbackCount nodes assigned via capped label bucket " + f"in ${(System.currentTimeMillis() - tLbFallback) / 1000.0}%.1fs")

    val joinedDf = graph.nodesDf
        .join(finalMatchesDf.select($"node_ID".as("mNodeId"), $"finalGroup"),graph.nodesDf("node_ID") === col("mNodeId"), "left")
        .join(neighborFallbackDf, graph.nodesDf("node_ID") === col("nfNodeId"), "left")
        .join(labelFallbackDf, graph.nodesDf("node_ID") === col("lfNodeId"), "left")
        .withColumn("g_group", coalesce($"finalGroup", $"neighborFallbackGroup", $"labelFallbackGroup", lit(smallestFinalGroup)))
        .withColumn("match_source", when($"finalGroup".isNotNull, lit("pattern")).when($"neighborFallbackGroup".isNotNull, lit("neighbour_fallback")).otherwise(lit("label_fallback")))
        .withColumn("g_group_merged", concat(lit("gM:"), $"g_group"))
        .select(graph.nodesDf("node_ID"), $"label", $"g_group", $"g_group_merged", $"match_source", $"propsJson")
        .cache()


    println()
    println("=" * 70)
    println("FINAL GROUP DISTRIBUTION — ALL NODES (sorted by size desc)")
    println("=" * 70)
    println(" %-55s | %12s | %8s".format("GROUP KEY", "NODE COUNT", "% TOTAL"))
    println("-" * 80)


    val totalNodes = joinedDf.count().toDouble
    joinedDf.groupBy("g_group").count()
        .orderBy(org.apache.spark.sql.functions.col("count").desc)
        .collect()
        .foreach { r =>
              val grp = r.getString(0)
              val cnt = r.getLong(1)
              val pct = cnt / totalNodes * 100.0
              println(" %-55s | %12d | %7.2f%%".format(grp, cnt, pct))
        }

    println(" %-55s | %12d | %7.2f%%".format("TOTAL", totalNodes.toLong, 100.0))
    println("=" * 70)
    println()
    println("=" * 70)
    println("MATCH SOURCE BREAKDOWN (annotation-time, stored in parquet)")
    println("=" * 70)
    println(" %-25s | %12s | %8s".format("MATCH SOURCE", "NODE COUNT", "% TOTAL"))
    println("-" * 55)
    joinedDf.groupBy("match_source", "label").count()
        .orderBy(org.apache.spark.sql.functions.col("match_source"), org.apache.spark.sql.functions.col("count").desc)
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
    println("GGD-COMPLIANT ANNOTATION SUMMARY")
    println("=" * 70)
    println(f"  Total nodes annotated  : ${totalNodes.toLong}%,d")
    println(f"  Final groups           : $numFinalGroups%,d")
    println(f"  Semantic relations     : ${allPairs.size}%,d  (merge-blocked only — shard relations dropped)")
    println(f"  Neighbor-fallback nodes: $neighborFallbackCount%,d")
    val unmatchedPct = if (totalNodes > 0) unmatchedCount.toDouble / totalNodes * 100.0 else 0.0
    println(f"  Unmatched (anti-join)  : $unmatchedCount%,d  ($unmatchedPct%.2f%% of total)")
    println(f"  Annotation wall-clock  : ${annotationTimeSecs}%.2fs")
    println(f"  AQE / numParts         : true / $numParts  |  checkpoint: $useCheckpoint")
    println("=" * 70)
    println()

    (joinedDf, semanticRelationsDf)
  }

  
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
          println("AWAIT BACKGROUND PROPS + EXPORT 3 PARQUET FILES")
          println("=" * 70)

          val prevBroadcastThreshold = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
          spark.conf.set("spark.sql.autoBroadcastJoinThreshold", (512 * 1024 * 1024).toString)


          val tPropsWait = System.currentTimeMillis()
          val propsMap   = Await.result(propsFuture, 20.minutes)
          val propsWait  = (System.currentTimeMillis() - tPropsWait) / 1000.0
          println(f"Node properties ready — ${propsMap.size} nodes | waited ${propsWait}%.1fs")


          val tRelPropsWait = System.currentTimeMillis()
          val relPropsMap   = Await.result(relPropsFuture, 20.minutes)
          val relPropsWait  = (System.currentTimeMillis() - tRelPropsWait) / 1000.0
          println(f"Rel properties ready  — ${relPropsMap.size} rels  | waited ${relPropsWait}%.1fs")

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
          println(f"All 3 Parquet files written in ${writingTimeSecs}%.2fs")
  }

  def markAnchorRowsAsTheirOwnInstance(anchorRowsDf: DataFrame): DataFrame =
        anchorRowsDf
              .withColumn("isAnchor", lit(true))
              .withColumn("instanceId", col("matchedNodeId"))

 
  def attachAnchorIdToNeighbourRows(qualifyingPairs: DataFrame, anchorOnlyDf: DataFrame): DataFrame =
        qualifyingPairs
              .join(anchorOnlyDf,
                    qualifyingPairs("anchorId") === anchorOnlyDf("matchedNodeId") &&
                    qualifyingPairs("qSigKey")  === anchorOnlyDf("patternGroup"))
              .select(
                    qualifyingPairs("neighborId").as("matchedNodeId"),
                    anchorOnlyDf("patternGroup"),
                    lit(false).as("isAnchor"),
                    qualifyingPairs("anchorId").as("instanceId"))
              .distinct()

  
  def combineAnchorAndNeighbourMatches(anchorOnlyDf: DataFrame, neighborMatchesDf: DataFrame): DataFrame =
        anchorOnlyDf
              .unionByName(neighborMatchesDf)
              .groupBy("matchedNodeId", "patternGroup")
              .agg(
                    max("isAnchor").as("isAnchor"),
                    min("instanceId").as("instanceId"))

  
  def choosePerNodeGroupAndInstance(matchesWithMergedGroupDf: DataFrame): DataFrame = {
        val hubChoiceDf = matchesWithMergedGroupDf
              .filter(col("isAnchor"))
              .groupBy("matchedNodeId")
              .agg(min(struct(col("mergedGroup"), col("instanceId"))).as("hubChoice"))

        val nbChoiceDf = matchesWithMergedGroupDf
              .filter(!col("isAnchor"))
              .groupBy("matchedNodeId", "mergedGroup")
              .agg(count(lit(1)).as("cnt"), min(col("instanceId")).as("instanceId"))
              .withColumn("rn", row_number().over(
                    Window.partitionBy("matchedNodeId").orderBy(col("cnt").desc, col("mergedGroup").asc)))
              .filter(col("rn") === 1)
              .select(col("matchedNodeId"), struct(col("mergedGroup"), col("instanceId")).as("nbChoice"))

        hubChoiceDf.join(nbChoiceDf, Seq("matchedNodeId"), "outer")
              .withColumn("chosen", coalesce(col("hubChoice"), col("nbChoice")))
              .select(
                    col("matchedNodeId").as("node_ID"),
                    col("chosen.mergedGroup").as("mergedGroup"),
                    col("chosen.instanceId").as("instanceId"))
  }

  
  def shardHashKey(instanceIdCol: org.apache.spark.sql.Column, nodeIdCol: org.apache.spark.sql.Column): org.apache.spark.sql.Column =
        coalesce(instanceIdCol, nodeIdCol)

  
  def mapPatternGroupRootsToTheirFinalGroups(
        matchesDf:      DataFrame,
        finalMatchesDf: DataFrame,
        mergeMap:       Map[String, String]
  ): Map[String, Seq[String]] = {

        val patternGroupToFinalGroups: Map[String, Seq[String]] = matchesDf
              .select(col("matchedNodeId").as("node_ID"), col("patternGroup"))
              .join(finalMatchesDf, "node_ID")
              .select("patternGroup", "finalGroup")
              .distinct()
              .collect()
              .groupBy(_.getString(0))
              .mapValues(_.map(_.getString(1)).toSeq)
              .toMap

     
        patternGroupToFinalGroups.toSeq
              .groupBy { case (patternGroup, _) => mergeMap.getOrElse(patternGroup, patternGroup) }
              .mapValues { entries => entries.flatMap(_._2).distinct }
              .toMap
  }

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

        val eStr = normalizedEdges(side.edges).map { e => val p = Seq(v2l.getOrElse(e.src, ""), v2l.getOrElse(e.dst, "")).sorted
          s"${p.head}-${e.label}-${p.last}"

        }.sorted.mkString("|")

        s"nodes[$nStr]|edges[$eStr]"
  }



  def computeAnnForSig(con: Vector[ConstraintObj]): Map[String, Ann] = con.map(c => lhsSignature(c.lhs)).distinct.map(s => s -> Ann(s"g:${hash(s)}", s)).toMap
  def hash(s: String): String = f"${scala.util.hashing.MurmurHash3.stringHash(s)}%08x"

  private def normalizedEdges(edges: Vector[CEdge]): Vector[CEdge] = edges.foldLeft((Vector.empty[CEdge], Set.empty[String])) { case ((acc, seen), e) =>
      val key = 
      if (e.src <= e.dst) s"${e.src}|${e.label}|${e.dst}" 
      else s"${e.dst}|${e.label}|${e.src}"

      if (seen(key)) (acc, seen) 
      else (acc :+ e, seen + key)

    }._1

 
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
