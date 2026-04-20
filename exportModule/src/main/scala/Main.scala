import org.apache.spark.sql.SparkSession
import exportModule.Neo4jExporter
import com.typesafe.config.ConfigFactory
import java.io.File

object Main {

  def main(args: Array[String]): Unit = {

    val conf = {
      val file = new File(System.getProperty("user.dir") + "/../conf/application.conf")
      if (file.exists()) ConfigFactory.parseFile(file).resolve()
      else ConfigFactory.load()
    }

    val uri       = conf.getString("neo4j.uri")
    val user      = conf.getString("neo4j.user")
    val pass      = conf.getString("neo4j.pass")
    val outputDir = conf.getString("neo4j.outputDir")

    val spark = SparkSession.builder()
      .appName("Neo4jExporter")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      Neo4jExporter.run(
        spark     = spark,
        outputDir = outputDir,
        uri       = uri,
        user      = user,
        pass      = pass
      )
    } finally {
      spark.stop()
    }
  }
}