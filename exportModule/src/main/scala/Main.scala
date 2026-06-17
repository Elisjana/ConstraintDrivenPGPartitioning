package convertModule

import org.apache.spark.sql.SparkSession
import com.typesafe.config.ConfigFactory
import java.io.File

object ConvertCsvToParquetMain {
  def main(args: Array[String]): Unit = {
        val conf = {
                val file = new File(System.getProperty("user.dir") + "/../conf/application.conf")
                if (!file.exists()) throw new RuntimeException(s"Config NOT FOUND: ${file.getAbsolutePath}")
                ConfigFactory.parseFile(file).resolve()
        }
        val spark = SparkSession.builder()
        .appName("AnnotationParquetExporter")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
        
        spark.sparkContext.setLogLevel("WARN")


    try {
      new ConvertCsvToParquet(spark, conf).run()
    } finally {
      spark.stop()
    }
  }
}