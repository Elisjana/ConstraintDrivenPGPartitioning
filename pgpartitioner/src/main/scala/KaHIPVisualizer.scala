package pgpartitioner

import java.io.File
import scala.sys.process._

// ═══════════════════════════════════════════════════════════════════════════════
// KaHIPVisualizer
//
// Calls partitioner_visualizer.py which reads CSVs from statsDir
// and writes PNG plots + PDF report to plotsDir.
//
// Usage:
//   KaHIPVisualizer.run(scriptPath, statsDir, plotsDir)
// ═══════════════════════════════════════════════════════════════════════════════

object KaHIPVisualizer {

  val SCRIPT_PATH = "/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/plot_pgpartitioner.py"
  val STATS_DIR   = "/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/output/partitioner-viz/stats"
  val PLOTS_DIR   = "/mnt/slow/home/yelisjana/ConstraintDrivenPGPartitioning/output/partitioner-viz/plots"

  // ── Public API ──────────────────────────────────────────────────────────────

  def run(
    scriptPath: String = SCRIPT_PATH,
    statsDir:   String = STATS_DIR,
    plotsDir:   String = PLOTS_DIR
  ): Unit = {
    val dir = new File(plotsDir)
    if (!dir.exists()) dir.mkdirs()

    println(s"[KaHIPVisualizer] statsDir  = $statsDir")
    println(s"[KaHIPVisualizer] plotsDir  = $plotsDir")
    println(s"[KaHIPVisualizer] script    = $scriptPath")

    val cmd = Seq(
      "python3", scriptPath,
      "--csv_dir", statsDir,
      "--out_dir", plotsDir
    )

    println(s"[KaHIPVisualizer] Running: ${cmd.mkString(" ")}")

    val sb  = new StringBuilder
    val log = ProcessLogger(
      line => { println(s"[KaHIPVisualizer] $line"); sb.append(line).append("\n") },
      err  => { println(s"[KaHIPVisualizer:err] $err"); sb.append(err).append("\n") }
    )
    val exit = Process(cmd).!(log)

    if (exit != 0) {
      println(s"[KaHIPVisualizer] WARNING: script exited with code $exit")
      println(sb.toString())
    } else {
      println(s"[KaHIPVisualizer] Done. Plots written to $plotsDir")
    }
  }
}