package pgpartitioner

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._


object buildSHINERinput {

    final case class Config(
        keepOnlyIntraPartitionEdges: Boolean = false
    )

    def buildNodesFinal(
        nodesOrigDF: DataFrame,
        refinedNodesDF: DataFrame
    ): DataFrame = {

    val partDF = refinedNodesDF
        .select(col("node_ID").cast("long").as("node_ID"),
                col("partition").cast("int").as("partition"))
        .dropDuplicates("node_ID")

    nodesOrigDF
        .withColumn("node_ID", col("node_ID").cast("long"))
        .join(partDF, Seq("node_ID"), "left")
        .withColumn("partition", coalesce(col("partition"), lit(-1)).cast("int"))
    }


    def buildRelsFinal(
        relsOrigDF: DataFrame,
        nodesFinal: DataFrame,
        cfg: Config
    ): DataFrame = {

    val nodeParts = nodesFinal
        .select(col("node_ID").cast("long").as("node_ID"),
                col("partition").cast("int").as("partition"))

    val withSrc = relsOrigDF
        .withColumn("src_ID", col("src_ID").cast("long"))
        .withColumn("dst_ID", col("dst_ID").cast("long"))
        .join(nodeParts.withColumnRenamed("node_ID", "src_ID")
            .withColumnRenamed("partition", "srcPartition"),
            Seq("src_ID"), "left")


    val withBoth = withSrc
        .join(nodeParts.withColumnRenamed("node_ID", "dst_ID")
            .withColumnRenamed("partition", "dstPartition"),
            Seq("dst_ID"), "left")
        .withColumn("srcPartition", coalesce(col("srcPartition"), lit(-1)).cast("int"))
        .withColumn("dstPartition", coalesce(col("dstPartition"), lit(-1)).cast("int"))
        .withColumn("partition", col("srcPartition"))

   
    val result = if (cfg.keepOnlyIntraPartitionEdges)
        withBoth.filter(col("srcPartition") === col("dstPartition"))
    else
        withBoth

    result
      .withColumnRenamed("src_ID", "src")
      .withColumnRenamed("dst_ID", "dst")
    }


}