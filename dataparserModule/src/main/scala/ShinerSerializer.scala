package dataparserModule

import java.nio.file.{Files, Paths, Path}
import java.nio.charset.StandardCharsets
import scala.util.Try
import scala.collection.mutable
import scala.collection.JavaConverters._
import ujson._
import utils.CommonUtils



object shinerSerializer {

    case class Node(varName: String, label: String)
    case class Edge(varName: String, label: String, src: String, dst: String)
    case class Side(nodes: Vector[Node], edges: Vector[Edge])

    case class ConstraintRec(
        id: String,
        dataset: String,
        ctype: String,    
        lhs: Side,
        rhs: Option[Side] 
    )

    private val nodeRe   = """(?i)^\s*Node:\s*([A-Za-z0-9_]+)\s+Label:([A-Za-z0-9_]+)\s*$""".r
    private val edgeRe   = """(?i)^\s*Edge:\s*([A-Za-z0-9_]+)\s+Label:([A-Za-z0-9_]+)\s+Source:([A-Za-z0-9_]+)\s+Target:([A-Za-z0-9_]+)\s*$""".r
    private val lhsHdr   = """(?i)^----\s*Source\s+Graph\s+Pattern\s*:\s*----\s*$""".r
    private val rhsHdr   = """(?i)^--------\s*Target\s+Graph\s+Pattern\s*--------\s*$""".r
    private val ignoreHr = """(?i)^\s*-{2,}\s*Source\s+Constraints\s*-{2,}\s*$""".r

    private def toVar(raw: String): String = {
        val clean = raw.stripSuffix("_t")
        "n" + clean.replaceAll("""[^A-Za-z0-9_]""", "_")
    }


    private def parseSide(lines: Vector[String], nodes: mutable.LinkedHashMap[String, Node], isRhs: Boolean): Side = {
        val edges = mutable.ArrayBuffer[Edge]()

        lines.foreach {
            case nodeRe(id, label) =>
                val v = toVar(id)
                if (!nodes.contains(v)) {
                    nodes.put(v, Node(v, label))
                }

            case edgeRe(evar, label, src, dst) =>
                val uniqueEVar = if (isRhs) evar + "_new" else evar
                edges += Edge(uniqueEVar, CommonUtils.normalizeRelLabel(label), toVar(src), toVar(dst))
            case _ => 
        }
        Side(nodes.values.toVector, edges.toVector)
    }

    private def splitSections(all: Vector[String]): (Vector[String], Vector[String]) = {
        val lhsStart = all.indexWhere { case lhsHdr() => true; case _ => false }
        val rhsStart = all.indexWhere { case rhsHdr() => true; case _ => false }
        if (lhsStart == -1) sys.error("Missing '----Source Graph Pattern----' header.")
        
        val lhsBlock = {
            val end = if (rhsStart == -1) all.length else rhsStart
            all.slice(lhsStart + 1, end).filterNot(s => s.trim.isEmpty || ignoreHr.findFirstIn(s).nonEmpty)
        }
        val rhsBlock = if (rhsStart == -1) Vector.empty else all.drop(rhsStart + 1).filterNot(_.trim.isEmpty)
        (lhsBlock, rhsBlock)
    }

    private def listTxt(dir: Path): Vector[Path] = {
        if (!Files.exists(dir) || !Files.isDirectory(dir)) Vector.empty
        else Files.list(dir).iterator().asScala.filter(p => Files.isRegularFile(p) && p.getFileName.toString.toLowerCase.endsWith(".txt")).toVector
    }

    private def constraintToJson(c: ConstraintRec): Value = {
        val lhsNodes = c.lhs.nodes.map(n => Obj("var" -> n.varName, "label" -> n.label))
        val lhsEdges = c.lhs.edges.map(e => Obj("var" -> e.varName, "label" -> e.label, "src" -> e.src, "dst" -> e.dst))
        
        val obj = Obj(
            "id" -> c.id, "dataset" -> c.dataset, "type" -> c.ctype,
            "lhs" -> Obj("nodes" -> Arr(lhsNodes:_*), "edges" -> Arr(lhsEdges:_*))
        )

        c.rhs.foreach { rhs =>
            val rhsEdges = rhs.edges.map(e => Obj("var" -> e.varName, "label" -> e.label, "src" -> e.src, "dst" -> e.dst))
            obj("rhs") = Obj("nodes" -> Arr(lhsNodes:_*), "edges" -> Arr(rhsEdges:_*))
        }
        obj
    }

    def processDataset(datasetDir: Path, version: String, outRoot: Path): Unit = {
        val dataset = datasetDir.getFileName.toString
        val ggdDir = if (Files.exists(datasetDir.resolve("GGDs"))) datasetDir.resolve("GGDs") else datasetDir.resolve("ggds")
        val targets = listTxt(ggdDir).map("GGD" -> _)

        if (targets.isEmpty) return

        val outDir = outRoot.resolve(dataset.toLowerCase.replaceAll("""\s+""", "-")).resolve(version.toLowerCase)
        Files.createDirectories(outDir)
        val outJsonl = outDir.resolve("shiner_constraints.jsonl")

        val linesOut = mutable.ArrayBuffer[String]()
        var idx = 1

        targets.sortBy(_._2.toString).foreach { case (ctype, path) =>
            val raw = Files.readAllLines(path, StandardCharsets.UTF_8).asScala.toVector
            val (lhsLines, rhsLines) = splitSections(raw)
            val sharedNodes = mutable.LinkedHashMap[String, Node]()
            
            val lhs = parseSide(lhsLines, sharedNodes, isRhs = false)
            val rhs = if (ctype == "GGD" && rhsLines.nonEmpty) Some(parseSide(rhsLines, sharedNodes, isRhs = true)) else None

            linesOut += ujson.write(constraintToJson(ConstraintRec(s"${ctype}_${"%04d".format(idx)}", dataset, ctype, lhs, rhs)))
            idx += 1
        }

        Files.write(outJsonl, linesOut.mkString("\n").getBytes(StandardCharsets.UTF_8))
        println(s"[OK] Wrote ${linesOut.size} Inference-Ready GGDs to $outJsonl")
    }

    def processAll(inputRoot: Path, version: String, outRoot: Path): Unit = {
        if (!Files.isDirectory(inputRoot)) return
        Files.list(inputRoot).iterator().asScala
            .filter(Files.isDirectory(_))
            .toVector.sortBy(_.toString)
            .foreach { ds =>
                processDataset(ds, version, outRoot)
            }
    }
}