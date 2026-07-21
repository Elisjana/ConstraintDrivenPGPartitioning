package pgpartitioner

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import java.io.File
import java.nio.file.{Files, StandardCopyOption}



object Uncoarsening {

      def uncoarsenSpark(
            spark: SparkSession,
            nodesSidDF: DataFrame,   
            idMapDF: DataFrame,      
            assignment: Array[Int],
            outBase: String

      ): DataFrame = {

            import spark.implicits._

            val bcPart = spark.sparkContext.broadcast(assignment)

            val df = nodesSidDF
                  .join(idMapDF, Seq("sid"), "left")
                  .select(col("node_ID"), col("sid"), col("vid").cast("long").as("vid"))
                  .mapPartitions { it =>
                        val part = bcPart.value
                        it.map { row =>
                              val nodeId = row.getAs[Long]("node_ID")
                              val sid    = row.getAs[String]("sid")
                              val vidOpt = Option(row.getAs[Long]("vid"))
                              val p = vidOpt match {
                                    case None => -1
                                    case Some(vid1) =>
                                          val idx = (vid1 - 1).toInt
                                          if (idx < 0 || idx >= part.length) -1 else part(idx)
                              }
                              (nodeId, sid, p)
                        }
                  }
                  .toDF("node_ID", "sid", "partition")
                  .persist(StorageLevel.MEMORY_AND_DISK)

            val uncoarsenedDir = s"$outBase/uncoarsened.part.dir"
            val uncoarsenedOut = new File(s"$outBase/uncoarsened.part")


            df.orderBy(col("node_ID"))
                  .select(col("partition").cast("string"))
                  .write.mode("overwrite")
                  .text(uncoarsenedDir)

            val partFile = new File(uncoarsenedDir).listFiles()
                  .find(f => f.getName.startsWith("part-") && f.getName.endsWith(".txt"))
                  .getOrElse(throw new RuntimeException(s"No part-*.txt found in $uncoarsenedDir"))

            Files.move(partFile.toPath, uncoarsenedOut.toPath, StandardCopyOption.REPLACE_EXISTING)
            println(s"[UNCOARSENING] Done. Wrote: ${uncoarsenedOut.getAbsolutePath}")

            df
      }
}
