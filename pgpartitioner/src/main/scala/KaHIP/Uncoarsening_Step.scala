package pgpartitioner

import java.io.{File, PrintWriter}


object Uncoarsening {
    /**
     * PG-SPARC uncoarsening (semantic-preserving):
     * Assign partition per merged semantic group (gM) based on its super-vertex (SV),
     * then propagate to all original nodes.
     *
     * @param coarsePart partition per SV (KaHIP output), size = numSV
     * @param nodeToGM original node -> gM id, size = numNodes
     * @param gmToSV gM id -> SV id, size = numGM
     * @param k number of partitions
     * @param outFile file where node-level partitioning will be stored
     * @return node partition assignment, size = numNodes
     */

    def uncoarsenPreservingGroups(
        coarsePart: Array[Int],
        nodeToGM: Array[Int],
        gmToSV: Array[Int],
        k: Int,
        outFile: File

    ): Array[Int] = {
        require(k > 1)
        require(coarsePart.nonEmpty, "coarsePart empty")
        require(nodeToGM.nonEmpty, "nodeToGM empty")
        require(gmToSV.nonEmpty, "gmToSV empty")


        // -------------------------------------------------
        // Step 1: assign partition to each gM (semantic unit)
        // -------------------------------------------------
        val gmPart = Array.ofDim[Int](gmToSV.length)
        var gm = 0
        while (gm < gmToSV.length) {
            val sv = gmToSV(gm)
            require(sv >= 0 && sv < coarsePart.length,
                s"gmToSV($gm)=$sv out of [0,${coarsePart.length})")

            val p = coarsePart(sv)
            require(p >= 0 && p < k,
                s"coarsePart($sv)=$p out of [0,$k)")

            gmPart(gm) = p
            gm += 1
        }

        // -------------------------------------------------
        // Step 2: propagate partition to original nodes
        // -------------------------------------------------
        val nodePart = Array.ofDim[Int](nodeToGM.length)
        var v = 0
        while (v < nodeToGM.length) {
            val g = nodeToGM(v)
            require(g >= 0 && g < gmPart.length,
                s"nodeToGM($v)=$g out of [0,${gmPart.length})")

            nodePart(v) = gmPart(g)
            v += 1
        }
        nodePart
    }


        // -------------------------------------------------
        // Step 3: write node-level partitioning to file
        // -------------------------------------------------
        def uncoarsenAndWrite(
            coarsePart: Array[Int],
            nodeToGM: Array[Int],
            gmToSV: Array[Int],
            k: Int,
            outFile: File

        ): Array[Int] = {

            val nodePart = uncoarsenPreservingGroups(coarsePart, nodeToGM, gmToSV, k, outFile)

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
            scala.io.Source.fromFile(partFile).getLines().filter(_.nonEmpty).map(_.trim.toInt).toArray
        }
}