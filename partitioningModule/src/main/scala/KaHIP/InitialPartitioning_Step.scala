package partitioningModule

import com.typesafe.config.{Config, ConfigFactory}
import java.io.{File, PrintWriter}
import scala.sys.process._
import scala.io.Source



final case class KaHIPConfig(
      kaffpa:        File,
      graphChecker:  Option[File],
      mode:          String      = "strong",
      k:             Int,
      seeds:         Seq[Int]    = Seq(42, 7, 13, 101, 202),
      imbalance:     Double      = 0.05,
      mmapIO:        Boolean     = false,
      validateGraph: Boolean     = false,
      extraArgs:     Seq[String] = Seq.empty
)

final case class SeedResult(
      seed:         Int,
      balanceRatio: Double,
      cut:          Long,
      isBest:       Boolean,
      elapsedMs:    Long
)

final case class KaHIPRunSummary(
      k:           Int,
      mode:        String,
      imbalance:   Double,
      totalNodes:  Int,
      seedResults: Seq[SeedResult],
      bestSeed:    Int,
      bestCut:     Long,
      bestBalance: Double,
      totalMs:     Long
)

object KaHIPRunner {

      val conf: Config = {
            val config = ConfigFactory.load().resolve()
            println(s"[DEBUG] Loaded config; activeDataset=${config.getString("activeDataset")}")
            config
      }

      def fromAppConf(
            conf:          Config,
            k:             Int,
            mode:          String      = "eco",
            seeds:         Seq[Int]    = Seq(42, 7, 13, 101, 202),
            imbalance:     Double      = 2.0,
            mmapIO:        Boolean     = false,
            validateGraph: Boolean     = false,
            extraArgs:     Seq[String] = Seq.empty


      ): (String, KaHIPConfig) = {

            val rootDir = conf.getString("paths.rootDir")
            val kaffpa  = new File(scala.util.Try(conf.getString("kahip.kaffpaPath")).getOrElse(s"$rootDir/tools/kahip/deploy/kaffpa"))
            val checker = new File(scala.util.Try(conf.getString("kahip.checkerPath")).getOrElse(s"$rootDir/tools/kahip/deploy/graph_checker"))

            val cfg = KaHIPConfig(
                  kaffpa        = kaffpa,
                  graphChecker  = if (checker.exists()) Some(checker) else None,
                  mode          = mode,
                  k             = k,
                  seeds         = seeds,
                  imbalance     = imbalance,
                  mmapIO        = mmapIO,
                  validateGraph = validateGraph,
                  extraArgs     = extraArgs
            )

            (rootDir, cfg)
      }

      private def readPartFile(f: File): Array[Int] = {
                  val arr = Source.fromFile(f).getLines().filter(_.nonEmpty).map(_.trim.toInt).toArray
                  require(arr.nonEmpty, s"Partition file is empty: ${f.getAbsolutePath}")
                  arr
      }

      private def balanceRatio(
                  parts:            Array[Int],
                  k:                Int,
                  vertexWeightsOpt: Option[Array[Long]]

      ): Double = {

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

            if (ideal == 0.0) 
                  Double.PositiveInfinity 
            else 
                  maxW / ideal
      }

      private def parseCut(stdout: String): Long = {
                  val Cut = """(?m)^\s*cut\s+(\d+)\s*$""".r
                  Cut.findFirstMatchIn(stdout).map(_.group(1).toLong).getOrElse(Long.MaxValue)
      }


      def writeSeedResultsCSV(summary: KaHIPRunSummary, statsDir: String): Unit = {
            val dir = new File(statsDir)
            if (!dir.exists()) dir.mkdirs()

            val f1 = new File(dir, s"kahip_seeds_k${summary.k}.csv")
            val pw1 = new PrintWriter(f1, "UTF-8")
            try {
                  pw1.println("seed,balance_ratio,cut,is_best,elapsed_ms,elapsed_s")
                  summary.seedResults.foreach { r => pw1.println(f"${r.seed},${r.balanceRatio}%.6f,${r.cut},${r.isBest},${r.elapsedMs},${r.elapsedMs / 1000.0}%.3f")}
            } finally 
                  pw1.close()

      println(s"[KaHIPRunner] CSV: ${f1.getAbsolutePath}")



      val f2 = new File(dir, s"kahip_summary_k${summary.k}.csv")
      val pw2 = new PrintWriter(f2, "UTF-8")
      try {
            pw2.println("metric,value")
            pw2.println(s"k,${summary.k}")
            pw2.println(s"mode,${summary.mode}")
            pw2.println(s"imbalance_tolerance,${summary.imbalance}")
            pw2.println(s"total_supernodes,${summary.totalNodes}")
            pw2.println(s"best_seed,${summary.bestSeed}")
            pw2.println(s"best_cut,${summary.bestCut}")
            pw2.println(f"best_balance_ratio,${summary.bestBalance}%.6f")
            pw2.println(s"total_seeds_run,${summary.seedResults.length}")
            pw2.println(s"total_time_ms,${summary.totalMs}")
            pw2.println(f"total_time_s,${summary.totalMs / 1000.0}%.3f")
            pw2.println(s"avg_time_per_seed_ms,${summary.totalMs / summary.seedResults.length}")

      } finally 
            pw2.close()

      println(s"[KaHIPRunner] CSV: ${f2.getAbsolutePath}")
      }


      def writePartitionSizesCSV(
            parts:            Array[Int],
            k:                Int,
            vertexWeightsOpt: Option[Array[Long]],
            statsDir:         String

      ): Unit = {
            val dir     = new File(statsDir)
            if (!dir.exists()) 
                  dir.mkdirs()

            val weights = vertexWeightsOpt.getOrElse(Array.fill(parts.length)(1L))
            val partW   = Array.fill[Long](k)(0L)
            val partCnt = Array.fill[Int](k)(0)

            var i = 0

            while (i < parts.length) {
                  val p = parts(i)
                  if (p >= 0 && p < k) { partW(p) += weights(i); partCnt(p) += 1 }
                  i += 1
            }
            val total = partW.sum.toDouble
            val ideal = total / k

            val f  = new File(dir, s"kahip_partition_sizes_k$k.csv")
            val pw = new PrintWriter(f, "UTF-8")
            try {
                  pw.println("partition,supernode_count,node_weight,ideal_weight,imbalance_pct")
                  (0 until k).foreach { p =>
                        val imb = if (ideal == 0) 0.0 else (partW(p) - ideal) / ideal * 100.0
                        pw.println(f"$p,${partCnt(p)},${partW(p)},${ideal.toLong},$imb%.2f")
                  }

            } finally 
            pw.close()

            println(s"[KaHIPRunner] CSV: ${f.getAbsolutePath}")
      }


      def runBest(
            cfg:              KaHIPConfig,
            graphFile:        File,
            outPartFile:      File,
            workingDir:       File,
            vertexWeightsOpt: Option[Array[Long]] = None,
            csvOutDir:        Option[String]      = None

      ): Array[Int] = {

            require(cfg.kaffpa.exists(),  s"kaffpa not found: ${cfg.kaffpa.getAbsolutePath}")
            require(graphFile.exists(),   s"Graph not found: ${graphFile.getAbsolutePath}")

            if (outPartFile.getParentFile != null && !outPartFile.getParentFile.exists())
                  outPartFile.getParentFile.mkdirs()

            if (cfg.validateGraph) {
                  cfg.graphChecker.foreach { gc =>
                  require(gc.exists(), s"graph_checker not found: ${gc.getAbsolutePath}")
                  val exit = Process(Seq(gc.getAbsolutePath, graphFile.getAbsolutePath), workingDir).!
                  require(exit == 0, s"graph_checker failed (exit=$exit).")
                  }
            }

      def cmd(seed: Int, outFile: File): Seq[String] = {
            val base = Seq(
                  cfg.kaffpa.getAbsolutePath,
                  graphFile.getAbsolutePath,
                  s"--preconfiguration=${cfg.mode}",
                  s"--k=${cfg.k}",
                  s"--seed=$seed",
                  s"--imbalance=${cfg.imbalance * 100}",
                  "--output_filename", outFile.getAbsolutePath
            ) ++ cfg.extraArgs

            if (cfg.mmapIO) base :+ "--mmap_io" else base
      }

      val totalStart                         = System.currentTimeMillis()
      var bestParts: Array[Int]              = Array.emptyIntArray
      var bestBal:   Double                  = Double.PositiveInfinity
      var bestCut:   Long                    = Long.MaxValue
      var bestSeed:  Int                     = -1
      val seedResults                        = scala.collection.mutable.ArrayBuffer[SeedResult]()

      cfg.seeds.foreach { seed =>
            val seedStart = System.currentTimeMillis()
            val tmpOut    = new File(outPartFile.getParentFile, s"${outPartFile.getName}.seed$seed")
            if (tmpOut.exists()) tmpOut.delete()

            val c = cmd(seed, tmpOut)
            println(s"[KaHIPRunner] Running: ${c.mkString(" ")}")

            val sb  = new StringBuilder
            val log = ProcessLogger(
                  line => sb.append(line).append("\n"),
                  err  => sb.append(err).append("\n")
            )


      val exit = Process(c, workingDir).!(log)
      require(exit == 0, s"kaffpa failed (exit=$exit) for seed=$seed")
      require(tmpOut.exists(), s"Partition file not created: ${tmpOut.getAbsolutePath}")

      val parts     = readPartFile(tmpOut)
      val bal       = balanceRatio(parts, cfg.k, vertexWeightsOpt)
      val cut       = parseCut(sb.toString())
      val elapsedMs = System.currentTimeMillis() - seedStart

      println(f"[KaHIPRunner] seed=$seed balanceRatio=$bal%.4f cut=$cut elapsedMs=$elapsedMs")

      def feasible(b: Double) = b <= 1.0 + cfg.imbalance
      val thisFeasible = feasible(bal)
      val bestFeasible = feasible(bestBal)

      val better =
            if (thisFeasible && bestFeasible) 
                  cut < bestCut
            else if (thisFeasible) 
                  true
            else if (bestFeasible) 
                  false
            else 
                  bal < bestBal
          
      if (better) {
          bestBal   = bal
          bestCut   = cut
          bestSeed  = seed
          bestParts = parts

          if (outPartFile.exists()) 
                outPartFile.delete()

          java.nio.file.Files.copy(tmpOut.toPath, outPartFile.toPath)
      }

      seedResults += SeedResult(seed, bal, cut, isBest = false, elapsedMs)
    }

      val finalResults = seedResults.map(r => r.copy(isBest = r.seed == bestSeed)).toSeq
      require(bestParts.nonEmpty, "No partition result produced")
      println(f"[KaHIPRunner] BEST: balanceRatio=$bestBal%.4f cut=$bestCut -> ${outPartFile.getAbsolutePath}")

      val summary = KaHIPRunSummary(
            k           = cfg.k,
            mode        = cfg.mode,
            imbalance   = cfg.imbalance,
            totalNodes  = bestParts.length,
            seedResults = finalResults,
            bestSeed    = bestSeed,
            bestCut     = bestCut,
            bestBalance = bestBal,
            totalMs     = System.currentTimeMillis() - totalStart
            )

            csvOutDir.foreach { dir =>
                  writeSeedResultsCSV(summary, dir)
                  writePartitionSizesCSV(bestParts, cfg.k, vertexWeightsOpt, dir)
            }

            bestParts
      }
}