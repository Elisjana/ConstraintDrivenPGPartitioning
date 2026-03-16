package shinerModule

import org.apache.spark.sql.SparkSession
import com.typesafe.config.{ConfigFactory, Config => TSConfig}
import org.apache.spark.sql.functions.{max, col}
import java.io.File

object Main {

  def main(args: Array[String]): Unit = {
    val conf: TSConfig = {
      val cwd = new File(System.getProperty("user.dir"))
      val projectRoot = if (cwd.getName == "shinerModule") cwd.getParentFile else cwd
      val configFile = new File(projectRoot, "conf/application.conf")
      ConfigFactory.parseFile(configFile).resolve()
    }

    val spark = SparkSession.builder()
          .appName("shinerModule")
          .master("local[*]")
          .config("spark.sql.ui.retainedExecutions", "0") 
          .config("spark.ui.enabled", "false")
          .getOrCreate()

    try {
      // 1. Read the execution mode from config (defaulting to per_partition if not set)
      // You can also pass this via args(0) if you prefer CLI control
      val executionMode = if (conf.hasPath("shiner.mode")) conf.getString("shiner.mode") else "per_partition"

      // 2. Base Configuration Setup
      // We create a helper function to generate the config for a specific partition or mode
      def getCfg(mode: String, partId: Int) = ShinerRunner.Config(
        mode              = conf.getString("shiner.mode"),
        partition         = partId,
        nodesFinalParquet = conf.getString("shiner.nodesFinalParquet"),
        relsFinalParquet  = conf.getString("shiner.relsFinalParquet"),
        outDir            = conf.getString("shiner.outDir"),
        shinerHome        = conf.getString("shiner.shinerHome"),
        shinerJarName     = conf.getString("shiner.shinerJarName"),
        constraintsJsonl  = conf.getString("shiner.constraintsJsonl"),
        nodeIdCol         = conf.getString("shiner.nodeIdCol"),
        nodePartCol       = conf.getString("shiner.nodePartCol"),
        nodeLabelCol      = Some(conf.getString("shiner.nodeLabelCol")),
        nodePropsCol      = Some(conf.getString("shiner.nodePropsCol")),
        srcIdCol          = conf.getString("shiner.srcIdCol"),
        dstIdCol          = conf.getString("shiner.dstIdCol"),
        relTypeCol        = Some(conf.getString("shiner.relTypeCol")),
        relPropsCol       = Some(conf.getString("shiner.relPropsCol"))
      )

      // 3. Execution Logic
      executionMode match {
        
        case "whole_dataset" =>
          println(">>> Starting sHINER for the WHOLE DATASET")
          val cfg = getCfg("whole_dataset", 0)
          ShinerRunner.run(spark, cfg)


        case "per_partition" =>
          println(">>> Starting sHINER in PER_PARTITION mode")
          
          // Automatically detect the max partition ID in the nodes parquet
          val nodePartCol = conf.getString("shiner.nodePartCol")
          val maxPartRow = spark.read.parquet(conf.getString("shiner.nodesFinalParquet"))
            .select(max(col(nodePartCol)))
            .collect()
            

          val maxPartition = if (maxPartRow.head.get(0) != null) maxPartRow.head.getInt(0) else 0 
          println(s">>> Detected partitions from 0 to $maxPartition. Starting loop...")

          // Loop through each partition and run sHINER
          for (p <- 0 to maxPartition) {
            println(s"\n--- PROCESSING PARTITION: $p ---")
            val cfg = getCfg("per_partition", p)

            // This call goes to ShinerRunner
            ShinerRunner.run(spark, cfg)
          }

        case _ => 
          println(s"Unknown mode: $executionMode. Please use 'per_partition' or 'whole_dataset'.")
      }

    } catch {
      case e: Exception => 
        println(s"Execution failed: ${e.getMessage}")
        e.printStackTrace()
    } finally {
      spark.stop()
    }
  }
}