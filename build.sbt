
ThisBuild / scalaVersion := "2.12.17"
val sparkVer     = "3.4.1"
val neoDriverVer = "4.4.12"


// Root aggregator (no sources here)
lazy val root = (project in file("."))
  .settings(
    name := "ConstraintAwarePGPartitioner",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core"  % sparkVer % "provided",
      "org.apache.spark" %% "spark-sql"   % sparkVer % "provided",
      "org.apache.spark" %% "spark-mllib" % sparkVer % "provided",
      "org.neo4j.driver" %  "neo4j-java-driver" % neoDriverVer,
      "com.lihaoyi" %% "ujson"   % "3.1.2",
      "com.lihaoyi" %% "upickle" % "3.1.2",
      "org.scalameta" %% "munit" % "1.0.0" % Test
    ),
    Compile / run / fork := true,
    Compile / run / javaOptions ++= Seq("-Xmx6G")
  )


