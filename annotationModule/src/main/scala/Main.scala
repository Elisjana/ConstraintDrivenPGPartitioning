package annotationModule

import org.neo4j.driver.{AuthTokens, GraphDatabase, SessionConfig}

object Main {

    def main(args: Array[String]): Unit = {

        //################################################################### READ INPUT ################################################################################################
        val path =
            if (args.nonEmpty) args(0)
            else "/mnt/c/Projects/PhD/ConstraintDrivenPGPartitioning/JsonOutput/ldbc/v1/constraints.jsonl"


        //################################################################### NEO4J CONFIGURATIONS #######################################################################################
        val uri  = sys.env.getOrElse("NEO4J_URI",  "bolt://localhost:7687")
        val db   = sys.env.getOrElse("NEO4J_DB",   "neo4j")
        val user = sys.env.getOrElse("NEO4J_USER", "neo4j")
        val pass = sys.env.getOrElse("NEO4J_PASS", "password")

        println(s"[main] Loading constraints from: $path")
        val constraints = SemanticGroupAnnotation.loadConstraints(path, echo = true)
        println(s"[main] Total constraints loaded: ${constraints.size}")

        var parsed = 0
        var ok     = 0
        var fail   = 0

        //################################################################### CONNECT ONCE TO NEO4J AND RUN ANNOTATIONS #######################################################################################
        val driver = GraphDatabase.driver(uri, AuthTokens.basic(user, pass))
        try {
            val session = driver.session(SessionConfig.forDatabase(db))
            try {
                val ping = session.run("RETURN 1 AS ok").single().get("ok").asInt()
                if (ping == 1) println("Connected to Neo4j successfully! Authentication OK.")

                constraints.foreach { c =>
                    parsed += 1
                    try {
                        println("\n====================================================")
                        println(s"Running annotation for: ${c.id} (${c.ctype})")
                        println("====================================================")

                        SemanticGroupAnnotation.runConstraint(
                        session       = session,
                        c             = c,
                        isDebugMode   = true,       
                        maxRowsPreview = Some(10),  
                        batchSize     = 2000
                        )

                        ok += 1

                    } catch {
                        case e: Exception =>
                        println(s"[${c.id}] run failed: ${e.getMessage}")
                        e.printStackTrace()

                        fail += 1
                    }
                }

            } finally {
                session.close()
            }

        }finally {
        driver.close()
        }

        println("\n\n")
        println(s"Annotation completed. Parsed: $parsed, Succeeded: $ok, Failed: $fail.")
    }
}