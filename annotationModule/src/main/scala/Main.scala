package annotationModule

import org.neo4j.driver._
import com.typesafe.config.{Config, ConfigFactory}
import java.io.File
import java.util.concurrent.TimeUnit

object Main {
  def main(args: Array[String]): Unit = {

    val conf: Config = {
      val file = new File(System.getProperty("user.dir") + "/../conf/application.conf")
      if (!file.exists()) throw new RuntimeException(s"Config NOT FOUND: ${file.getAbsolutePath}")
      ConfigFactory.parseFile(file).resolve()
    }

    val constraintsPath = conf.getString("paths.jsonConstraints")
    val uri             = conf.getString("neo4j.uri")
    val db              = conf.getString("neo4j.db")
    val user            = conf.getString("neo4j.user")
    val pass            = conf.getString("neo4j.pass")

    // Each group uses 2 sessions (read + write) concurrently
    // Add 4 spare for index management and overhead
    val poolSize = (SemanticAnnotation.parallelism * 2) + 4

    println("═" * 80)
    println(s"[main] STARTING SEMANTIC ANNOTATION")
    println(s"[main] Constraints  : $constraintsPath")
    println(s"[main] Neo4j URI    : $uri")
    println(s"[main] Database     : $db")
    println(s"[main] Parallelism  : ${SemanticAnnotation.parallelism}")
    println(s"[main] Pool size    : $poolSize")
    println(s"[main] Strategy     : grouped by LHS — LHS runs once per group")
    println("═" * 80)

    val driver = GraphDatabase.driver(
      uri,
      AuthTokens.basic(user, pass),
      org.neo4j.driver.Config.builder()
        .withMaxConnectionPoolSize(poolSize)
        .withConnectionAcquisitionTimeout(120, TimeUnit.SECONDS)
        .withConnectionTimeout(30, TimeUnit.SECONDS)
        .withMaxConnectionLifetime(1, TimeUnit.HOURS)
        .withConnectionLivenessCheckTimeout(30, TimeUnit.SECONDS)
        .build()
    )

    val t0      = System.currentTimeMillis()
    var success = false

    try {

       // ── Phase 1: Load constraints ──────────────────────────────────────────
      val t1          = System.currentTimeMillis()
      val constraints = SemanticAnnotation.loadConstraints(constraintsPath, echo = true)
      println(f"[main] Constraints loaded in ${(System.currentTimeMillis() - t1) / 1000.0}%.2fs")


      // ── Phase 2: Semantic annotation ──────────────────────────────────────
      val t2 = System.currentTimeMillis()
      SemanticAnnotation.computeAnnotations(driver, db, constraints)
      println(f"[main] Annotation phase completed in ${(System.currentTimeMillis() - t2) / 1000.0}%.2fs")


      // ── Phase 3: Export statistics to CSV ─────────────────────────────────
      println("═" * 80)
      println("[main] STARTING STATS EXPORT")
      val t3 = System.currentTimeMillis()
      AnnotationStatsExporter.run(driver, db, constraints)
      println(f"[main] Stats export completed in ${(System.currentTimeMillis() - t3) / 1000.0}%.2fs")


      success = true


    } catch {
      case e: Exception =>
        println(s"[main] FATAL ERROR: ${e.getMessage}")
        e.printStackTrace()
    } finally {
      driver.close()
    }

    val elapsed = (System.currentTimeMillis() - t0) / 1000.0
    println("═" * 80)
    if (success) {
      println("[main] SUCCESS")
      println(f"[main] Total elapsed : ${elapsed}%.2fs")
      println(s"[main] Annotations stored in Neo4j database: $db")
      println(s"[main] Verify: MATCH (n) WHERE n.gGroup IS NOT NULL RETURN n.gGroup, count(n) ORDER BY count(n) DESC")
    } else {
      println("[main] FAILED")
      println(f"[main] Elapsed before failure: ${elapsed}%.2fs")
    }
    println("═" * 80)

    if (!success) System.exit(1)


  }
}