package annotationModule

import org.neo4j.driver.{AuthTokens, GraphDatabase, SessionConfig}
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

        //################################################################### READ INPUT ################################################################################################
        val path =
            if (args.nonEmpty) args(0)
            else conf.getString("paths.jsonConstraints")

        //################################################################### NEO4J CONFIGURATIONS #######################################################################################
        val uri  = conf.getString("neo4j.uri")
        val db   = conf.getString("neo4j.db")
        val user = conf.getString("neo4j.user")
        val pass = conf.getString("neo4j.pass")

        val limit: Int = conf.getInt("query-tuning.limit")
        val batchSize: Int = conf.getInt("query-tuning.maxbatchsize")
        val pageSize: Int = conf.getInt("query-tuning.pageSize")

        val maxPreview: Int = conf.getInt("query-tuning.maxRowsPreview")

        val constraintBatchSizebatchSize: Int = conf.getInt("constraint-tuning.constraintBatchSize")


        println(s"[main] Loading constraints from: $path")
        val constraints = SemanticGroupAnnotation.loadConstraints(path, echo = true)

        println(s"[main] Total constraints loaded: ${constraints.size}")
        println(s"[main] Loading maxRows: $maxPreview")
        println(s"[main] Loading batchsize: $batchSize")
      
        var parsed = 0
        var ok     = 0
        var fail   = 0

        //################################################################### CONNECT ONCE TO NEO4J AND RUN ANNOTATIONS #######################################################################################
        val driver = GraphDatabase.driver(uri, AuthTokens.basic(user, pass))
        try {
            val session = driver.session(SessionConfig.forDatabase(db))
            try {
                val ping = session.run("RETURN 1 AS ok").single().get("ok").asInt()
                if (ping == 1) 
                    println("Connected to Neo4j successfully! Authentication OK.")


                constraints.foreach { c =>
                    parsed += 1
                    try {
                        println("\n==================================================")
                        println(s"Running annotation for: ${c.id} (${c.ctype})")
                        println("====================================================")

                        SemanticGroupAnnotation.runConstraint(
                            session       = session,
                            c             = c,
                            isDebugMode   = true,       
                            maxRowsPreview = Some(maxPreview),  
                            batchSize     = constraintBatchSizebatchSize
                        )

                        ok += 1

                    } catch {
                        case e: Exception =>
                        println(s"[${c.id}] run failed: ${e.getMessage}")
                        e.printStackTrace()

                        fail += 1
                    }
                }

                SemanticGroupAnnotation.ensureGroupIndex(session, label = "Entity")
                
                SemanticGroupAnnotation.assignAllUnmatchedToFallbackGroupAllLabels(session, "g_OTHER", batchSize)

                SemanticGroupAnnotation.printGroupStats(session)

                SemanticGroupAnnotation.printMultiGroupStatsAllLabels(session, constraints)

                SemanticGroupAnnotation.computeMergedGroupsAllLabels(
                    session      = session,
                    constraints  = constraints,
                    batchSize    = limit  
                )

                SemanticGroupAnnotation.printMergedGroupStatsAllLabels(
                    session           = session,
                    maxGroupsPerLabel = limit  
                )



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