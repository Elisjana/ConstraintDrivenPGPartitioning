package pgpartitioner

import com.typesafe.config.{Config, ConfigFactory}
import java.io.File
import scala.sys.process._
import scala.util.Try
import scala.io.Source

final case class KaHIPConfig(
    kaffpa: File,
    graphChecker: Option[File],
    mode: String = "strong",            // "fast" | "eco" | "strong"
    k: Int,
    seeds: Seq[Int] = Seq(42, 7, 13, 101, 202),       // allow multiple tries
    imbalance: Double = 0.05,         
    mmapIO: Boolean = false,
    validateGraph: Boolean = false,  
    extraArgs: Seq[String] = Seq.empty
)

object KaHIPRunner {

  def loadConfigFromRepo(): Config = {
    val baseDir  = new File(System.getProperty("user.dir"))
    val confFile = new File(baseDir.getParentFile, "conf/application.conf")
    require(confFile.exists(), s"application.conf not found: ${confFile.getAbsolutePath}")
    ConfigFactory.parseFile(confFile).resolve()
  }

  def fromAppConf(
      conf: Config,
      k: Int,
      mode: String = "eco",
      seeds: Seq[Int] = Seq(42, 7, 13, 101, 202), // multi-try by default
      imbalance: Double = 2.0,
      mmapIO: Boolean = false,
      validateGraph: Boolean = false,
      extraArgs: Seq[String] = Seq.empty
  ): (String, KaHIPConfig) = {

    val rootDir = conf.getString("paths.rootDir")
    val kaffpa  = new File(s"$rootDir/tools/kahip/deploy/kaffpa")
    val checker = new File(s"$rootDir/tools/kahip/deploy/graph_checker")

    val cfg = KaHIPConfig(
      kaffpa = kaffpa,
      graphChecker = if (checker.exists()) Some(checker) else None,
      mode = mode,
      k = k,
      seeds = seeds,
      imbalance = imbalance,
      mmapIO = mmapIO,
      validateGraph = validateGraph,
      extraArgs = extraArgs
    )
    (rootDir, cfg)
  }

  /** Read KaHIP partition file => part per vertex (0..k-1) */
  private def readPartFile(outPartFile: File): Array[Int] = {
    val arr = Source
      .fromFile(outPartFile)
      .getLines()
      .filter(_.nonEmpty)
      .map(_.trim.toInt)
      .toArray
    require(arr.nonEmpty, s"Partition file is empty: ${outPartFile.getAbsolutePath}")
    arr
  }

  /** Compute balance ratio (max part weight / ideal). Lower is better; 1.0 is perfect. */
  private def balanceRatio(parts: Array[Int], k: Int, vertexWeightsOpt: Option[Array[Long]]): Double = {
    val weights = vertexWeightsOpt.getOrElse(Array.fill(parts.length)(1L))
    require(weights.length == parts.length, s"weights.length=${weights.length} != parts.length=${parts.length}")

    val partW = Array.fill[Long](k)(0L)
    var i = 0
    while (i < parts.length) {
      val p = parts(i)
      if (p >= 0 && p < k) partW(p) += weights(i)
      i += 1
    }
    val total = partW.sum.toDouble
    val ideal = total / k.toDouble
    val maxW  = partW.max.toDouble
    if (ideal == 0.0) Double.PositiveInfinity else maxW / ideal
  }

  /** Optional: parse cut from KaHIP stdout if you want (fallback: very large) */
  private def parseCut(stdout: String): Long = {
    // KaHIP prints "cut              20654" or similar
    val Cut = """(?m)^\s*cut\s+(\d+)\s*$""".r
    Cut.findFirstMatchIn(stdout).map(m => m.group(1).toLong).getOrElse(Long.MaxValue)
  }

  /**
    * Run KaHIP (possibly multiple seeds) and pick best:
    * 1) minimal balanceRatio
    * 2) then minimal cut
    *
    * vertexWeightsOpt:
    * - Provide supernode weights (size of merged_group) in the SAME order as vertices in graph file.
    * - If None, it falls back to balancing by vertex counts (weaker).
    */
  def runBest(
      cfg: KaHIPConfig,
      graphFile: File,
      outPartFile: File,
      workingDir: File,
      vertexWeightsOpt: Option[Array[Long]] = None
  ): Array[Int] = {

    require(cfg.kaffpa.exists(), s"kaffpa not found: ${cfg.kaffpa.getAbsolutePath}")
    require(graphFile.exists(), s"Graph not found: ${graphFile.getAbsolutePath}")

    if (outPartFile.getParentFile != null && !outPartFile.getParentFile.exists())
      outPartFile.getParentFile.mkdirs()

    // Validate METIS only if requested
    if (cfg.validateGraph) {
      cfg.graphChecker.foreach { gc =>
        require(gc.exists(), s"graph_checker not found: ${gc.getAbsolutePath}")
        val checkCmd = Seq(gc.getAbsolutePath, graphFile.getAbsolutePath)
        val checkExit = Process(checkCmd, workingDir).!
        require(checkExit == 0, s"graph_checker failed (exit=$checkExit). Check METIS formatting.")
      }
    }

    // KaHIP arg base
    def cmd(seed: Int, outFile: File): Seq[String] = {
      val base = Seq(
        cfg.kaffpa.getAbsolutePath,
        graphFile.getAbsolutePath,
        s"--preconfiguration=${cfg.mode}", // fast|eco|strong
        s"--k=${cfg.k}",
        s"--seed=$seed",
        s"--imbalance=${cfg.imbalance}",
        "--output_filename", outFile.getAbsolutePath
      ) ++ cfg.extraArgs

      if (cfg.mmapIO) base :+ "--mmap_io" else base
    }

    // Run multiple seeds, pick best
    var bestParts: Array[Int] = Array.emptyIntArray
    var bestBal: Double = Double.PositiveInfinity
    var bestCut: Long = Long.MaxValue

    cfg.seeds.foreach { seed =>
      val tmpOut = new File(outPartFile.getParentFile, s"${outPartFile.getName}.seed$seed")
      if (tmpOut.exists()) tmpOut.delete()

      val c = cmd(seed, tmpOut)
      println(s"[KaHIPRunner] Running: ${c.mkString(" ")}")

      val sb = new StringBuilder
      val log = ProcessLogger(line => sb.append(line).append("\n"), err => sb.append(err).append("\n"))
      val exit = Process(c, workingDir).!(log)
      require(exit == 0, s"kaffpa failed (exit=$exit) for seed=$seed")
      require(tmpOut.exists(), s"Partition file not created: ${tmpOut.getAbsolutePath}")

      val parts = readPartFile(tmpOut)
      val bal   = balanceRatio(parts, cfg.k, vertexWeightsOpt)
      val cut   = parseCut(sb.toString())

      println(f"[KaHIPRunner] seed=$seed balanceRatio=$bal%.4f cut=$cut")

      val better =
        (bal < bestBal) || (math.abs(bal - bestBal) < 1e-9 && cut < bestCut)

      if (better) {
        bestBal = bal
        bestCut = cut
        bestParts = parts
        // also copy best to the requested outPartFile
        if (outPartFile.exists()) outPartFile.delete()
        java.nio.file.Files.copy(tmpOut.toPath, outPartFile.toPath)
      }
    }

    require(bestParts.nonEmpty, "No partition result produced")
    println(f"[KaHIPRunner] BEST: balanceRatio=$bestBal%.4f cut=$bestCut -> ${outPartFile.getAbsolutePath}")
    bestParts
  }
}