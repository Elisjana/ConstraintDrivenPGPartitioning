package partitioningModule

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._



object buildSHINERinput {

  def build(
      nodesOrigDF:      DataFrame,
      relsOrigDF:       DataFrame,
      allAssignmentsDF: DataFrame,
      ghostEdgesDF:     DataFrame
      

  ): (DataFrame, DataFrame) = {

        val nodesOut = nodesOrigDF
            .withColumn("node_ID", col("node_ID").cast("long"))
            .join(allAssignmentsDF, Seq("node_ID"), "inner")
            .withColumn("partition", coalesce(col("partition"), lit(-1)).cast("int"))

        val relTypeCol =
            if (relsOrigDF.columns.contains("rel_Type")) "rel_Type"
            else if (relsOrigDF.columns.contains("label")) "label"
            else throw new RuntimeException(s"Cannot find edge type column. Available: ${relsOrigDF.columns.mkString(", ")}")

        
        val nativeInPart = allAssignmentsDF.filter(!col("is_ghost")).select("node_ID", "partition")

        val relsNorm = relsOrigDF
            .withColumn("src_ID", col("src_ID").cast("long"))
            .withColumn("dst_ID", col("dst_ID").cast("long"))
            .select(col("src_ID"), col("dst_ID"), col(relTypeCol).as("label"))

      
        val edgesViaSrc = relsNorm
            .join(nativeInPart.withColumnRenamed("node_ID", "src_ID"), Seq("src_ID"), "inner")
            .select(col("src_ID"), col("dst_ID"), col("label"), col("partition"))

        val edgesViaDst = relsNorm
            .join(nativeInPart.withColumnRenamed("node_ID", "dst_ID"), Seq("dst_ID"), "inner")
            .select(col("src_ID"), col("dst_ID"), col("label"), col("partition"))

            

        val nativeEdges = edgesViaSrc.union(edgesViaDst).distinct()

        val ghostEdges = ghostEdgesDF.select("src_ID", "dst_ID", "label", "partition")

        val allEdges = nativeEdges.union(ghostEdges).distinct()

        val nodePartitionPairs = nodesOut.select(col("node_ID"), col("partition")).distinct()

        val relsOut = allEdges
            .join(nodePartitionPairs.withColumnRenamed("node_ID", "src_ID"), Seq("src_ID", "partition"), "left_semi")
            .join(nodePartitionPairs.withColumnRenamed("node_ID", "dst_ID"), Seq("dst_ID", "partition"), "left_semi")
            .withColumnRenamed("src_ID", "src")
            .withColumnRenamed("dst_ID", "dst")

        (nodesOut, relsOut)
    }

  def buildNodesFinal(nodesOrigDF: DataFrame, refinedNodesDF: DataFrame): DataFrame = {
      val partDF = refinedNodesDF
        .select(col("node_ID").cast("long").as("node_ID"), col("partition").cast("int").as("partition"))
        .dropDuplicates("node_ID")

      nodesOrigDF
        .withColumn("node_ID", col("node_ID").cast("long"))
        .join(partDF, Seq("node_ID"), "left")
        .withColumn("partition", coalesce(col("partition"), lit(-1)).cast("int"))
  }


  def buildRelsFinal(relsOrigDF: DataFrame, nodesFinal: DataFrame, cfg: Any): DataFrame = {
    
    val nodeParts = nodesFinal
        .select(col("node_ID").cast("long").as("node_ID"), col("partition").cast("int").as("partition"))
    
    val withSrc = relsOrigDF
        .withColumn("src_ID", col("src_ID").cast("long"))
        .withColumn("dst_ID", col("dst_ID").cast("long"))
        .join(nodeParts.withColumnRenamed("node_ID", "src_ID").withColumnRenamed("partition", "srcPartition"), Seq("src_ID"), "left")
    
    withSrc.join(nodeParts.withColumnRenamed("node_ID", "dst_ID").withColumnRenamed("partition", "dstPartition"), Seq("dst_ID"), "left")
        .withColumn("srcPartition", coalesce(col("srcPartition"), lit(-1)).cast("int"))
        .withColumn("dstPartition", coalesce(col("dstPartition"), lit(-1)).cast("int"))
        .filter(col("srcPartition") === col("dstPartition"))
        .withColumn("partition", col("srcPartition"))

        .withColumnRenamed("src_ID", "src")
        .withColumnRenamed("dst_ID", "dst")
  }
}
