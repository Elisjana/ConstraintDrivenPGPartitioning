package shinerModule

import ggd.ERRunner
import org.apache.spark.sql.SparkSession
import java.io.ByteArrayInputStream



object ShinerTest {
    
    def main(args: Array[String]): Unit = {
           val gPath = "/mnt/c/Projects/PhD/ConstraintDrivenPGPartitioning/reasoning_shiner/part=0/graph_part_0"
            val cPath = "/mnt/c/Projects/PhD/ConstraintDrivenPGPartitioning/reasoning_shiner/part=0/ggds/config.json"
            val outPath = "/mnt/c/Projects/PhD/ConstraintDrivenPGPartitioning/reasoning_shiner/part=0/shiner_output"

            // ADD A NEWLINE (\n) AT THE VERY BEGINNING
            // This satisfies the first readLine() call and prevents the NPE at line 81
            val input = s"\n\\j $gPath\n\\g $cPath\n\\e\n\\c graph_part_0,$outPath\n\\q\n"

            System.setIn(new java.io.ByteArrayInputStream(input.getBytes))


            // Run it exactly like your working version
            ggd.ERRunner.main(Array("/mnt/c/Projects/PhD/ConstraintDrivenPGPartitioning/reasoning_shiner/part=0/configrunner.json"))
        }
}


