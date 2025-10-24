package dataparserModule
import java.nio.file.{Files, Paths}

object Main {

    def main(args: Array[String]): Unit = {
        val inputRoot = Paths.get("constraints")
        val version   = if (args.nonEmpty) args(0) else "v1"
        val outRoot   = Paths.get("JsonOutput")

        ConstraintSerializer.processAll(inputRoot, version, outRoot)
    }
}