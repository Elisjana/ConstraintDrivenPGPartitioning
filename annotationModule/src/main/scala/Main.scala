package annotationModule

import scala.io.Source
import ujson._



object Main {

    private def readNonEmptyLines(path: String): Vector[String] = {
        val src = Source.fromFile(path, "UTF-8")
        try src.getLines().map(_.trim).filter(_.nonEmpty).toVector
        finally src.close()
    }

    def main(args: Array[String]): Unit = {
   
        val path = "/mnt/c/Projects/PhD/ConstraintDrivenPGPartitioning/JsonOutput/ldbc/v1/constraints.jsonl"
        val src = Source.fromFile(path, "UTF-8")
        val uri  = sys.env.getOrElse("NEO4J_URI",  "bolt://localhost:7687")
        val db   = sys.env.getOrElse("NEO4J_DB",   "neo4j")
        val user = sys.env.getOrElse("NEO4J_USER", "neo4j")
        val pass = sys.env.getOrElse("NEO4J_PASS", "password")
        var parsed  = 0
        var pending = 0
        val buf = new StringBuilder

        try {
            for (line <- src.getLines()) {
                pending += 1
                if (buf.nonEmpty) 
                    buf.append('\n')
                    buf.append(line)

                    SemanticGroupAnnotation.parseConstraint(buf.toString) match {
                        case Some(constraint) =>
                            parsed += 1
                            try {
                                println(s"Running annotation for constraint: ${constraint.id} (${constraint.ctype})")
                                SemanticGroupAnnotation.runConstraint(uri, user, pass, db, constraint)

                                } catch {
                                    case e: Exception =>
                                        println(s"[${constraint.id}] run failed: ${e.getMessage}")
                                    }
                                    
                                buf.clear()

                        case None => ()
                    }
            }

            if (buf.nonEmpty) {
                SemanticGroupAnnotation.parseConstraint(buf.toString) match {
                    case Some(constraint) =>
                        parsed += 1
                        try {
                            println(s"Running annotation for constraint (EOF): ${constraint.id} (${constraint.ctype})")
                            SemanticGroupAnnotation.runConstraint(uri, user, pass, db, constraint)
                            } catch {
                                case e: Exception =>
                                println(s"[${constraint.id}] run failed at EOF: ${e.getMessage}")
                            }
                    case None => ()
                }
            }

            } finally {
                src.close()
            }

            println(s"Annotation phase completed. Parsed objects: $parsed. Lines read: $pending.")
  }
}