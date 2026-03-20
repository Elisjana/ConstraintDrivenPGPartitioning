package pgpartitioner

import java.io.{File, PrintWriter}

/**
 * Uncoarsening for the "NO-SPLIT gM" pipeline:
 *
 * Coarsening produces supernodes exactly equal to g_group_merged (gM).
 * Therefore:
 *   gM == SV  (1-to-1)
 *
 * So uncoarsening is simply:
 *   nodePart[v] = coarsePart[ nodeToGM[v] ]
 */
object Uncoarsening {

  def uncoarsenNoSplitGM(
      coarsePart: Array[Int],
      nodeToGM: Array[Int],
      k: Int
  ): Array[Int] = {

    require(k > 1, s"k must be > 1, got $k")
    require(coarsePart.nonEmpty, "coarsePart empty")
    require(nodeToGM.nonEmpty, "nodeToGM empty")


    val nodePart = Array.ofDim[Int](nodeToGM.length)

    var v = 0
    while (v < nodeToGM.length) {
      val g = nodeToGM(v)
      require(
        g >= 0 && g < coarsePart.length,
        s"nodeToGM($v)=$g out of [0,${coarsePart.length})"
      )

      val p = coarsePart(g)
      require(
        p >= 0 && p < k,
        s"coarsePart($g)=$p out of [0,$k)"
      )

      nodePart(v) = p
      v += 1
    }

    nodePart
  }

  /**
    * UNCOARSEN and WRITE node partitioning to file (one partition id per line).
  */
  def uncoarsenAndWriteNoSplitGM(
      coarsePart: Array[Int],
      nodeToGM: Array[Int],
      k: Int,
      outFile: File
  ): Array[Int] = {

    val nodePart = uncoarsenNoSplitGM(coarsePart, nodeToGM, k)

    if (outFile.getParentFile != null && !outFile.getParentFile.exists())
      outFile.getParentFile.mkdirs()

    val pw = new PrintWriter(outFile)
    try {
      nodePart.foreach(p => pw.println(p))
    } finally {
      pw.close()
    }

    nodePart
  }

  def readPartFile(partFile: File): Array[Int] = {
    require(partFile.exists(), s"Partition file not found: ${partFile.getAbsolutePath}")
    scala.io.Source
      .fromFile(partFile)
      .getLines()
      .filter(_.nonEmpty)
      .map(_.trim.toInt)
      .toArray
  }
}