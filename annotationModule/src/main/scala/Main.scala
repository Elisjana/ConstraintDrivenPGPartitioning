package annotationModule

import scala.io.Source
import ujson._



object Main {

    def main(args: Array[String]): Unit = {
        val path = "/mnt/c/Projects/PhD/ConstraintDrivenPGPartitioning/JsonOutput/ldbc/v1/constraints.jsonl"

        val uri  = sys.env.getOrElse("NEO4J_URI",  "bolt://localhost:7687")
        val db   = sys.env.getOrElse("NEO4J_DB",   "neo4j")
        val user = sys.env.getOrElse("NEO4J_USER", "neo4j")
        val pass = sys.env.getOrElse("NEO4J_PASS", "password")

        val src = Source.fromFile(path, "UTF-8")
        var parsed = 0
        var ok = 0
        var fail = 0

        try {
            for (line <- src.getLines().map(_.trim).filter(_.nonEmpty)) {
                SemanticGroupAnnotation.parseConstraint(line) match {
                    case Some(constraint) =>
                        parsed += 1
                        try {
                            println(s"Running annotation for: ${constraint.id} (${constraint.ctype})")
                            SemanticGroupAnnotation.runConstraint(
                                driverUri       = uri,
                                user            = user,
                                pass            = pass,
                                dbName          = db,
                                c               = constraint,
                                isDebugMode     = true,
                                maxRowsPreview  = Some(10),
                                batchSize       = 200
                            )
                            ok += 1

                        } catch {
                            case e: Exception =>
                                println(s"[${constraint.id}] run failed: ${e.getMessage}")
                                fail += 1
                        }

                    case None =>
                        println(s"[skip] Not a valid JSON object: $line")
                }
            }

        } finally src.close()

        println(s"Annotation completed. Parsed: $parsed, Succeeded: $ok, Failed: $fail.")
    }
}