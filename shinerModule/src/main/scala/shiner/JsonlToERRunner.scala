package shinerModule

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import scala.io.Source

object JsonlToERRunnerGGDs {

  case class ConvertResult(configPath: String, ruleCount: Int)

  def convert(
      jsonlPath: String,
      outDir: String,
      graphName: String,
      maxRules: Option[Int] = None,
      availableLabels: Option[Set[String]] = None // Parameter for filtering
  ): ConvertResult = {
    val lines = Source.fromFile(jsonlPath).getLines().toList
    val outPath = Paths.get(outDir)
    if (!Files.exists(outPath)) Files.createDirectories(outPath)

    // Keywords to ignore during label extraction
    val keywords = Set("CONSTRUCT", "MATCH", "WHERE", "AND", "OR", "DISTINCT", "CREATE")
    val labelRegex = """\b[A-Z][a-zA-Z0-9_]+\b""".r

    var count = 0
    val ruleFiles = lines.flatMap { line =>
      // Extract labels mentioned in the GGD text
      val mentionedLabels = labelRegex.findAllIn(line).toSet -- keywords
      
      // Determine if the rule is applicable to this specific partition
      val isApplicable = availableLabels match {
        case Some(allowed) => mentionedLabels.forall(label => allowed.contains(label))
        case None => true
      }

      if (isApplicable && (maxRules.isEmpty || count < maxRules.get)) {
        val ruleFileName = s"rule_$count.ggd"
        Files.write(outPath.resolve(ruleFileName), line.getBytes(StandardCharsets.UTF_8))
        count += 1
        Some(ruleFileName)
      } else {
        None
      }
    }

    // Generate the config.json names list sHINER expects
    val configJson = s"""{
      "path": "${outPath.toAbsolutePath.toString.replace("\\", "/")}",
      "names": [${ruleFiles.map(f => s""""${f.stripSuffix(".ggd")}"""").mkString(",")}]
    }"""

    val configPath = outPath.resolve("config.json").toString
    Files.write(Paths.get(configPath), configJson.getBytes(StandardCharsets.UTF_8))

    ConvertResult(configPath, count)
  }
}