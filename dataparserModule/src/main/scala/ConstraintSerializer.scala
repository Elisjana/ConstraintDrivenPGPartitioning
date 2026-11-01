package dataparserModule

import java.nio.file.{Files, Paths, Path}
import java.nio.charset.StandardCharsets
import scala.util.Try
import scala.collection.mutable
import scala.collection.JavaConverters._
import ujson._


object ConstraintSerializer {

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

    private def toVar(raw: String): String = "n" + raw.replaceAll("""[^A-Za-z0-9_]""", "_")

    private def stripPrefix(label: String, dataset: String): String = {
        val prefix = dataset.toLowerCase.capitalize   
        if (label.startsWith(prefix)) label.drop(prefix.length) else label
    }

    private def parseSide(lines: Vector[String], dataset: String): Side = {
        val nodes = mutable.LinkedHashMap[String, Node]()
        val edges = mutable.ArrayBuffer[Edge]()

        lines.foreach {
            case nodeRe(id, label) =>
                val cleanLabel = stripPrefix(label, dataset)
                val v = toVar(id); nodes.getOrElseUpdate(v, Node(v, cleanLabel))

            case edgeRe(evar, label, src, dst) =>
                val cleanLabel = stripPrefix(label, dataset)
                edges += Edge(evar, CommonUtils.normalizeRelLabel(cleanLabel), toVar(src), toVar(dst))
            case _ =>
        }
        Side(nodes.values.toVector, edges.toVector)
    }


    private def splitSections(all: Vector[String]): (Vector[String], Vector[String]) = {
            val lhsStart = all.indexWhere { case lhsHdr() => true; case _ => false }
            val rhsStart = all.indexWhere { case rhsHdr() => true; case _ => false }
            if (lhsStart == -1) sys.error("Missing '----Source Graph Pattern----' header in TXT file.")
            val lhsBlock = {
                    val end = if (rhsStart == -1) all.length else rhsStart
                    all.slice(lhsStart + 1, end)
                        .filterNot(s => s.trim.isEmpty || ignoreHr.findFirstIn(s).nonEmpty)
            }
            val rhsBlock =
            if (rhsStart == -1) Vector.empty[String]
            else all.drop(rhsStart + 1).filterNot(_.trim.isEmpty)
            
            (lhsBlock, rhsBlock)
    }

    private def listChildren(dir: Path): Vector[Path] =
        if (!Files.isDirectory(dir)) Vector.empty
        else Files.list(dir).iterator().asScala.toVector

    private def listTxt(dir: Path): Vector[Path] = listChildren(dir).filter(p => Files.isRegularFile(p) && p.getFileName.toString.toLowerCase.endsWith(".txt"))


    private def constraintToJson(c: ConstraintRec): Value = {
        val lhsNodes = c.lhs.nodes.map(n => Obj("var" -> n.varName, "label" -> n.label))
        val lhsEdges = c.lhs.edges.map(e => Obj("var" -> e.varName, "label" -> e.label, "src" -> e.src, "dst" -> e.dst))

        val obj = Obj(
            "id"            -> c.id,
            "dataset"       -> c.dataset,
            "type"          -> c.ctype,
            "lhs"           -> Obj("nodes" -> Arr(lhsNodes:_*), "edges" -> Arr(lhsEdges:_*))
        )

        c.rhs.foreach { rhs =>
            val rhsNodes = rhs.nodes.map(n => Obj("var" -> n.varName, "label" -> n.label))
            val rhsEdges = rhs.edges.map(e => Obj("var" -> e.varName, "label" -> e.label, "src" -> e.src, "dst" -> e.dst))
            obj("rhs") = Obj("nodes" -> Arr(rhsNodes:_*), "edges" -> Arr(rhsEdges:_*))
        }
        obj
    }
    

    def processDataset(datasetDir: Path, version: String, outRoot: Path, selected: Seq[(String, String)] = Seq.empty): Unit = {
        val dataset = datasetDir.getFileName.toString
        val ggdDir  = datasetDir.resolve("GGDs")
        val gfdDir  = datasetDir.resolve("GFDs")
        val pkDir   = datasetDir.resolve("PG-KEYs")

        val targets: Vector[(String, Path)] =
        listTxt(ggdDir).map("GGD"  -> _) ++
        listTxt(gfdDir).map("GFD"  -> _) ++
        listTxt(pkDir ).map("PGKEY"-> _)

        if (targets.isEmpty) {
            println(s"[WARN] No TXT files under $datasetDir (skipping).")
            return
        }

        val outDir   = outRoot.resolve(dataset.toLowerCase.replaceAll("""\s+""","-")).resolve(version.toLowerCase)
        Files.createDirectories(outDir)
        val outJsonl = outDir.resolve("constraints.jsonl")
        val outMan   = outDir.resolve("manifest.json")

        val selectedIds = selected.toMap
        val missing = selected.map(_._1).filterNot(name => targets.exists(_._2.getFileName.toString == name))
        if (missing.nonEmpty)
            throw new RuntimeException(s"Selected constraint files not found under $datasetDir: ${missing.mkString(", ")}")

        val linesOut = mutable.ArrayBuffer[String]()
        val byFile   = mutable.Map[String, (String, String)]()
        val counts   = mutable.Map("GGD"->0, "GFD"->0, "PGKEY"->0).withDefaultValue(0)
        var idx = 1

        targets.sortBy(_._2.toString).foreach { case (ctype, path) =>
        val raw = Files.readAllLines(path, StandardCharsets.UTF_8).asScala.toVector
        
        val (lhsLines, rhsLines) = splitSections(raw)
        val lhs = parseSide(lhsLines, dataset)
        val rhs = if (ctype == "GGD" && rhsLines.nonEmpty) Some(parseSide(rhsLines, dataset)) else None
        val id = selectedIds.getOrElse(path.getFileName.toString, s"${ctype}_${"%04d".format(idx)}")

        val rec = ConstraintRec(
            id = id,
            dataset = dataset,
            ctype = ctype,
            lhs = lhs,
            rhs = rhs
        )

        val json = constraintToJson(rec)
        byFile(path.getFileName.toString) = (ctype, ujson.write(json))
        idx += 1
    }

    val order = if (selected.nonEmpty) selected.map(_._1) else targets.sortBy(_._2.toString).map(_._2.getFileName.toString)
    order.foreach { name =>
        val (ctype, line) = byFile(name)
        linesOut += line
        counts.update(ctype, counts(ctype) + 1)
    }
    if (selected.nonEmpty) println(s"[INFO] ${dataset}: selected ${selected.size} of ${targets.size} constraint files: ${selected.map { case (f, i) => s"$f=$i" }.mkString(" ")}")

    Files.write(outJsonl, linesOut.mkString("", "\n", "\n").getBytes(StandardCharsets.UTF_8))
    println(s"[OK] ${dataset}: wrote ${linesOut.size} constraints → $outJsonl")

    val manifest = Obj(
        "dataset"       -> dataset,
        "graph_version" -> version,
        "created_at"    ->  java.time.ZonedDateTime.now().toString,
        "source_root"   -> datasetDir.toString,
        "counts"        -> Obj(
            "GGD"   -> counts("GGD"),
            "GFD"   -> counts("GFD"),
            "PGKEY" -> counts("PGKEY")
        )
    )

    Files.write(outMan, ujson.write(manifest, indent = 2).getBytes(StandardCharsets.UTF_8))
        println(s"[OK] ${dataset}: wrote manifest → $outMan")
    }


    def processAll(inputRoot: Path, version: String, outRoot: Path): Unit = {
        if (!Files.isDirectory(inputRoot)) {
            System.err.println(s"[ERROR] Input root not found: $inputRoot")
            return
        }

        val datasets =
        listChildren(inputRoot)
            .filter(Files.isDirectory(_))
            .sortBy(_.getFileName.toString)

        if (datasets.isEmpty) {
            System.err.println(s"[WARN] No dataset folders under " + inputRoot)
            return
        }

        datasets.foreach { ds =>
            println(s"[INFO] → ${ds.getFileName}")
            processDataset(ds, version, outRoot)   
        }
        
    }

}

