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

    //al spark = SparkSession.builder().master("local[*]").getOrCreate()

    val spark = SparkSession.builder()
      .appName("shinerModule")
      .master("local[*]")
      .config("spark.sql.ui.retainedExecutions", "0") 
      .config("spark.ui.enabled", "false")                // Correct place
      .getOrCreate()


    try {
      // Correct Syntax for Creating the Config
      val cfg = ShinerRunner.Config(
        mode              = "per_partition",
        partition         = 0,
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

      // The actual call
      ShinerRunner.run(spark, cfg)

    } finally {
      spark.stop()
    }
  }
}