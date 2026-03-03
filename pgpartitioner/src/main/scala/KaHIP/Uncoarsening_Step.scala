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
 *
 * Notes / assumptions:
 * - nodeToGM maps each node index v (0..numNodes-1) to a gM index (0..numGM-1)
 * - coarsePart is KaHIP output per supervertex/SV (size = numSV = numGM),
 *   values are in [0, k).
 */
object Uncoarsening {

  /**
   * Pure uncoarsening (no file output).
   *
   * @param coarsePart partition per SV (KaHIP output), size = numSV == numGM
   * @param nodeToGM   node index -> gM index, size = numNodes
   * @param k          number of partitions
   * @return           node partition assignment, size = numNodes
   */
  def uncoarsenNoSplitGM(
      coarsePart: Array[Int],
      nodeToGM: Array[Int],
      k: Int
  ): Array[Int] = {

    require(k > 1, s"k must be > 1, got $k")
    require(coarsePart.nonEmpty, "coarsePart empty")
    require(nodeToGM.nonEmpty, "nodeToGM empty")

    // In NO-SPLIT pipeline, gM <-> SV is 1:1, so sizes must match by construction.
    // (If you keep gmToSV around elsewhere, it should be identity.)
    // We cannot verify numGM directly here, but we can validate indices safely.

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
   * Uncoarsen and write node partitioning to file (one partition id per line).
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

  /**
   * Read a KaHIP .part file (one partition id per line).
   * This returns the "coarsePart" array in SV order (0..numSV-1).
   */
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