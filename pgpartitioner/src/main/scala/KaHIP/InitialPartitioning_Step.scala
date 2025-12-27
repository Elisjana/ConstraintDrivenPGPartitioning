package pgpartitioner

import com.typesafe.config.{Config, ConfigFactory}
import java.io.File
import scala.sys.process._
import scala.util.Try

final case class KaHIPConfig(
    kaffpa: File,                 
    graphChecker: Option[File],   
    preconfiguration: String,     
    k: Int,
    seed: Int = 42
)

object KaHIPRunner {

    def loadConfigFromRepo(): Config = {
        val baseDir = new File(System.getProperty("user.dir"))
        val confFile = new File(baseDir.getParentFile, "conf/application.conf")
        require(confFile.exists(), s"application.conf not found: ${confFile.getAbsolutePath}")
        ConfigFactory.parseFile(confFile).resolve()
    }

    def fromAppConf(
        conf: Config,
        k: Int,
        preconfiguration: String = "ssocial",
        seed: Int = 42

    ): (String, KaHIPConfig) = {
        val rootDir = conf.getString("paths.rootDir")
        val kaffpa = new File(s"$rootDir/tools/kahip/deploy/kaffpa")
        val checker = new File(s"$rootDir/tools/kahip/deploy/graph_checker")

        val cfg = KaHIPConfig(
            kaffpa = kaffpa,
            graphChecker = if (checker.exists()) Some(checker) else None,
            preconfiguration = preconfiguration,
            k = k,
            seed = seed
        )
        (rootDir, cfg)
    }

    /**
     * Run KaHIP on a METIS graph.
     * - graphFile must be METIS format (unweighted: "n m" or weighted: "n m 1")
     * - output file will contain one partition id per line (0..k-1)
     */
    def run(cfg: KaHIPConfig, graphFile: File, outPartFile: File, workingDir: File): Array[Int] = {
        require(cfg.kaffpa.exists(), s"kaffpa not found: ${cfg.kaffpa.getAbsolutePath}")
        require(graphFile.exists(), s"Graph not found: ${graphFile.getAbsolutePath}")

        if (outPartFile.getParentFile != null && !outPartFile.getParentFile.exists())
        outPartFile.getParentFile.mkdirs()

        cfg.graphChecker.foreach { gc =>
            require(gc.exists(), s"graph_checker not found: ${gc.getAbsolutePath}")
            val checkCmd = Seq(gc.getAbsolutePath, graphFile.getAbsolutePath)
            val checkExit = Process(checkCmd, workingDir).!
            require(checkExit == 0, s"graph_checker failed (exit=$checkExit). Check METIS formatting.")
        }

    val kaffpaCmd = Seq(
        cfg.kaffpa.getAbsolutePath,
        graphFile.getAbsolutePath,
        "--k", cfg.k.toString,
        s"--preconfiguration=${cfg.preconfiguration}",
        "--seed", cfg.seed.toString,
        "--output_filename", outPartFile.getAbsolutePath
    )

    val exit = Process(kaffpaCmd, workingDir).!
    require(exit == 0, s"kaffpa failed (exit=$exit).")
    require(outPartFile.exists(), s"Partition file not created: ${outPartFile.getAbsolutePath}")

    val arr = scala.io.Source.fromFile(outPartFile).getLines().filter(_.nonEmpty).map(_.trim.toInt).toArray
    arr
  }
}