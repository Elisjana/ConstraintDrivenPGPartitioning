package partitioningModule

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.{FileSystem, Path}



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
            val uncoarsenedOutPath = s"$outBase/uncoarsened.part"

            df.orderBy(col("node_ID"))
                  .select(col("partition").cast("string"))
                  .write.mode("overwrite")
                  .text(uncoarsenedDir)

            val hadoopConf = spark.sparkContext.hadoopConfiguration
            val fs = FileSystem.get(hadoopConf)
            val dirPath = new Path(uncoarsenedDir)
            val partFilePath = fs.listStatus(dirPath)
                  .map(_.getPath)
                  .find(p => p.getName.startsWith("part-") && p.getName.endsWith(".txt"))
                  .getOrElse(throw new RuntimeException(s"No part-*.txt found in $uncoarsenedDir"))

            fs.rename(partFilePath, new Path(uncoarsenedOutPath))
            println(s"[UNCOARSENING] Done. Wrote: $uncoarsenedOutPath")

            df
      }
}
