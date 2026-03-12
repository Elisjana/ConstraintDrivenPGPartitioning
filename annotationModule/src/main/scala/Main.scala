package annotationModule

import org.neo4j.driver.{AuthTokens, GraphDatabase, SessionConfig, Transaction, TransactionWork}
import com.typesafe.config.{Config, ConfigFactory}
import java.io.File

object Main {

    def main(args: Array[String]): Unit = {

        val conf: Config = {
            val baseDir = System.getProperty("user.dir")
            val file    = new File(baseDir + "/conf/application.conf")
            println(s"Loading config from: ${file.getAbsolutePath}, exists=${file.exists()}")
            ConfigFactory.parseFile(file).resolve()
        }

        // --- 1. READ INPUT ---
        val path = if (args.nonEmpty) args(0) else conf.getString("paths.jsonConstraints")

        // --- 2. NEO4J CONFIGURATIONS ---
        val uri  = conf.getString("neo4j.uri")
        val db   = conf.getString("neo4j.db")
        val user = conf.getString("neo4j.user")
        val pass = conf.getString("neo4j.pass")

        val limit: Int = conf.getInt("query-tuning.limit")
        val batchSize: Int = conf.getInt("query-tuning.maxbatchsize")
        val constraintBatchSize: Int = conf.getInt("constraint-tuning.constraintBatchSize")

        println(s"[main] Loading constraints from: $path")
        val constraints = SemanticAnnotation.loadConstraints(path, true)
        println(s"[main] Total constraints loaded: ${constraints.size}")
      
        var parsed = 0
        var ok     = 0
        var fail   = 0

        // --- 3. CONNECT TO NEO4J ---
        val driver = GraphDatabase.driver(uri, AuthTokens.basic(user, pass))
        try {
            val session = driver.session(SessionConfig.forDatabase(db))
            try {
                // Connection Check
                val ping = session.run("RETURN 1 AS ok").single().get("ok").asInt()
                if (ping == 1) println("Connected to Neo4j successfully!")

                // --- 4. AUTO-RESET (CLEAN OLD DATA) ---
                println("[main] Cleaning old annotation properties to ensure fresh results...")
                session.writeTransaction(new TransactionWork[Unit] {
                    override def execute(tx: Transaction): Unit = {
                        tx.run("MATCH (n) REMOVE n.g_group, n.g_group_sig, n.g_group_merged, n.g_group_merged_key")
                    }
                })

                // --- 5. RUN PHASE 1: STRUCTURAL TAGGING ---
                constraints.foreach { c =>
                    parsed += 1
                    try {
                        println(s"\n[Phase 1] Processing: ${c.id}")
                        SemanticAnnotation.runConstraint(session, c, true, constraintBatchSize)
                        ok += 1
                    } catch {
                        case e: Exception =>
                            println(s"[${c.id}] run failed: ${e.getMessage}")
                            fail += 1
                    }
                }

                // --- 6. RUN PHASE 2: HIERARCHICAL MERGE ---
                println("\n" + "=" * 50)
                println("[Phase 2] Computing maximal structural merges...")
                println("=" * 50)
                SemanticAnnotation.computeMergedGroupsAllLabels(session, constraints)

                // --- 7. POST-PROCESSING & FINAL SUMMARY ---
                SemanticAnnotation.ensureGroupIndex(session, "Entity")
                SemanticAnnotation.assignAllUnmatchedToFallbackGroupAllLabels(session, "g_OTHER", batchSize)

                // This will now show the beautiful aggregated summary we built
                SemanticAnnotation.printMergedGroupStatsAllLabels(session, limit)

            } finally {
                session.close()
            }
        } finally {
            driver.close()
        }

        println(s"\nAnnotation completed. Parsed: $parsed, Succeeded: $ok, Failed: $fail.")
    }
}