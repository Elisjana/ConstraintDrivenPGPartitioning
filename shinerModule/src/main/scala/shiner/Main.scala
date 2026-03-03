package shinerModule

import org.apache.spark.sql.SparkSession
import com.typesafe.config.{ConfigFactory, Config}
import org.apache.log4j.{Level, Logger}
import org.apache.spark.sql.functions.max
import org.apache.spark.sql.functions.col
import java.io.File

object Main {

  private def parseArgs(args: Array[String]): Option[Int] = {
    val xs = args.toList.map(_.trim)
    xs match {
      case Nil => None 
      case _ =>
        val partIdx = xs.indexOf("--part")
        if (partIdx >= 0) {
          if (partIdx + 1 >= xs.length)
            throw new IllegalArgumentException("Missing value after --part. Example: --part 0")
          Some(xs(partIdx + 1).toInt)
        } else if (xs.contains("--all")) {
          None
        } else {
          println(s"[Main] Warning: unknown args: ${xs.mkString(" ")}. Supported: --all | --part N")
          None
        }
    }
  }

  def main(args: Array[String]): Unit = {

    val conf: Config = {
        val cwd = new File(System.getProperty("user.dir"))
        val projectRoot =
          if (cwd.getName == "shinerModule") cwd.getParentFile
          else cwd

        val configFile = new File(projectRoot, "conf/application.conf")
        if (!configFile.exists()) {
          throw new RuntimeException(
            s"Configuration file not found at ${configFile.getAbsolutePath}"
          )
        }

        println(s"[Main] Loading config from: ${configFile.getAbsolutePath}")
        ConfigFactory.parseFile(configFile).resolve()
  }

    
  val runOnlyPartition: Option[Int] = parseArgs(args)
  println(s"[Main] Target Partition Mode: ${runOnlyPartition.map(p => s"Partition $p").getOrElse("ALL PARTITIONS")}")

  

  // 2. Initialize Spark Session
  val spark = SparkSession.builder()
    .appName("GGD-Closure-Automation-Runner")
    .master("local[*]")   
    .getOrCreate()


  try {
      
      val nodesAll = spark.read.parquet(conf.getString("shiner.nodesFinalParquet"))

      val detectedK =
        nodesAll.select(max(col(conf.getString("shiner.nodePartCol")))).collect()(0).get(0) match {
          case null => 0
          case v    => v.toString.toInt + 1
        }

      val k = if (conf.hasPath("shiner.maxPartitions")) conf.getInt("shiner.maxPartitions") else detectedK

      val partitionsToRun: Seq[Int] = runOnlyPartition match {
        case Some(p) => Seq(p)
        case None    => 0 until k
      }

      println(s"[Main] Will run partitions: ${partitionsToRun.mkString(", ")} (k=$k)")


      val mode: String =
      if (args.nonEmpty && args(0).equalsIgnoreCase("whole")) 
            "whole_dataset"
      else 
            "per_partition"

      // 3. Create the Config for THIS specific partition
      val cfg = ShinerRunner.Config(
          mode                  = "per_partition",
          partition             = 0, 
          nodesFinalParquet     = conf.getString("shiner.nodesFinalParquet"),
          relsFinalParquet      = conf.getString("shiner.relsFinalParquet"),
          outDir                = conf.getString("shiner.outDir"),
          shinerHome            = conf.getString("shiner.shinerHome"),
          shinerJarName         = conf.getString("shiner.shinerJarName"),
          runconfigTemplatePath = conf.getString("shiner.runconfigTemplatePath"),
          constraintsJsonl      = conf.getString("shiner.constraintsJsonl"),
          
          nodeIdCol             = conf.getString("shiner.nodeIdCol"),
          nodePartCol           = conf.getString("shiner.nodePartCol"),
          nodeLabelCol          = Some(conf.getString("shiner.nodeLabelCol")),
          nodePropsCol          = Some(conf.getString("shiner.nodePropsCol")),

          srcIdCol              = conf.getString("shiner.srcIdCol"),
          dstIdCol              = conf.getString("shiner.dstIdCol"),
          srcPartCol            = conf.getString("shiner.srcPartCol"),
          dstPartCol            = conf.getString("shiner.dstPartCol"),
          relTypeCol            = Some(conf.getString("shiner.relTypeCol")),
          relPropsCol           = Some(conf.getString("shiner.relPropsCol")),

          maxPartitions         = if (conf.hasPath("shiner.maxPartitions")) Some(conf.getInt("shiner.maxPartitions")) else None,
          maxGGDsPerPartition   = if (conf.hasPath("shiner.maxGGDsPerPartition")) Some(conf.getInt("shiner.maxGGDsPerPartition")) else None
      )

      println(s"[DATASET] nodesFinalParquet = ${cfg.nodesFinalParquet}")
      println(s"[DATASET] relsFinalParquet  = ${cfg.relsFinalParquet}")
      println(s"[DATASET] outDir            = ${cfg.outDir}")
      println(s"[DATASET] mode              = ${cfg.mode}")

      println("[Main] Starting ShinerRunner Automation Loop...")
      
     
      // 3) Run
        if (mode == "whole_dataset") {
          println("=== Running SHINER on WHOLE DATASET ===")
          ShinerRunner.run(spark, cfg.copy(mode = "whole_dataset", partition = 0))

        } else {
          println("=== Running SHINER per partition ===")
          partitionsToRun.foreach { pId =>
            println(s"--- Processing Partition $pId ---")
            ShinerRunner.run(spark, cfg.copy(mode = "per_partition", partition = pId))
          }
        }

        println("[Main] Automation loop finished successfully.")



    } catch {
      case e: Exception => 
        println(s"[Main] ERROR during automation execution: ${e.getMessage}")
        e.printStackTrace()
    } finally {
      spark.stop()
      println("[Main] Spark Session stopped.")
    }
  }
}