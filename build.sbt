import sbt._
import sbt.Keys._
import sbt.librarymanagement.Resolver
import sbtassembly.AssemblyPlugin.autoImport._
import sbtassembly.MergeStrategy


val scala212     = "2.12.18"
val scala211     = "2.11.12"
val sparkV3      = "3.0.0"
val sparkV2      = "2.4.6"
val neo4jDriverV = "4.4.12"

ThisBuild / organization := "capPG"
ThisBuild / version      := "0.1.0-SNAPSHOT"

ThisBuild / resolvers += Resolver.mavenCentral

lazy val java11Settings = Seq(
  scalaVersion := scala212,
  javacOptions ++= Seq("-source", "11", "-target", "11"),

  Compile / run / fork := true,
  Test / fork := true
)

lazy val java8Settings = Seq(
  scalaVersion := scala211,
  javacOptions ++= Seq("-source", "1.8", "-target", "1.8"),
  scalacOptions += "-target:jvm-1.8",

  Compile / run / fork := true,
  Test / fork := true,
  run / javaHome := Some(file("/usr/lib/jvm/java-8-openjdk-amd64")),
  Compile / run / javaOptions ++= Seq(
    "-Xms2G",
    "-Xmx8G",
    "-Dspark.master=local[*]"

   )
  
)

lazy val commonSettings = Seq(
  scalacOptions ++= Seq(
    "-deprecation",
    "-feature",
    "-unchecked",
    "-encoding", "utf-8"
  ),
  libraryDependencies ++= Seq(
    "com.typesafe" % "config" % "1.4.3",
    "org.neo4j.driver" % "neo4j-java-driver" % neo4jDriverV
  ),
  Test / parallelExecution := false
)

lazy val dataparserModule = (project in file("dataparserModule"))
  .settings(commonSettings)
  .settings(java11Settings)
  .settings(
    name := "dataparserModule",
    libraryDependencies += "com.lihaoyi" %% "ujson" % "3.2.0"
  )


  lazy val annotationModule = (project in file("annotationModule"))
    .settings(commonSettings)
    .settings(java11Settings)
    .settings(
      name := "annotationModule",
      Compile / unmanagedResourceDirectories += (ThisBuild / baseDirectory).value / "conf",
      libraryDependencies ++= Seq(
       "org.apache.spark" %% "spark-core" % sparkV3 % "provided",
      "org.apache.spark" %% "spark-sql"  % sparkV3 % "provided",
        "com.lihaoyi"      %% "ujson"      % "3.2.0",
        "org.scala-lang.modules" %% "scala-parser-combinators" % "1.1.2",
        "org.roaringbitmap" % "RoaringBitmap" % "1.3.0",
        "com.typesafe" % "config" % "1.4.2"
      ),

      Compile / unmanagedJars += (ThisBuild / baseDirectory).value / "external-jars" / "neo4j-connector-apache-spark_2.12-4.1.2_for_spark_3.jar",

      assembly / assemblyMergeStrategy := {
          case PathList("javax", "xml", _*)             => MergeStrategy.first
          case PathList("javax", "inject", _*)          => MergeStrategy.first
          case PathList("javax", "activation", _*)      => MergeStrategy.first
          case PathList("com", "sun", "activation", _*) => MergeStrategy.first
          case PathList("org", "aopalliance", _*)       => MergeStrategy.first
          case PathList("org", "apache", "commons", "collections", _*) => MergeStrategy.first
          case PathList("org", "neo4j", _*)             => MergeStrategy.first
          case PathList("org", "reactivestreams", _*)   => MergeStrategy.first
          case "module-info.class"                      => MergeStrategy.discard
          case "git.properties"                         => MergeStrategy.discard
          case PathList("META-INF", xs @ _*) => xs match {
            case "MANIFEST.MF" :: Nil => MergeStrategy.discard
            case "services" :: _      => MergeStrategy.concat
            case _                    => MergeStrategy.discard
          }
          case "reference.conf" => MergeStrategy.concat
          case _                => MergeStrategy.first
        }

    )






lazy val shinerModule = (project in file("shinerModule"))
  .settings(commonSettings)
  .settings(java8Settings)
  .settings(
    name := "shinerModule",
    Compile / unmanagedResourceDirectories += (ThisBuild / baseDirectory).value / "conf",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % sparkV2 % "provided",
      "org.apache.spark" %% "spark-sql"  % sparkV2 % "provided",
      "com.typesafe"      % "config"     % "1.3.4",
      "com.lihaoyi"      %% "ujson"      % "0.7.1",
      "com.google.inject" % "guice"      % "4.0"
    ),


    mainClass in assembly := Some("shinerModule.Main"),

    assemblyMergeStrategy in assembly := {
      case x if x.endsWith("module-info.class")                  => MergeStrategy.discard
      case x if x == "META-INF/MANIFEST.MF"                      => MergeStrategy.discard
      case x if x.startsWith("META-INF/services/")               => MergeStrategy.first
      case x if x.startsWith("META-INF/")                        => MergeStrategy.discard

      case x if x.endsWith("org/slf4j/impl/StaticLoggerBinder.class") => MergeStrategy.discard
      case x if x.endsWith("org/slf4j/impl/StaticMDCBinder.class")    => MergeStrategy.discard
      case x if x.endsWith("org/slf4j/impl/StaticMarkerBinder.class") => MergeStrategy.discard
      case x if x.contains("org/apache/log4j")                        => MergeStrategy.discard

      case _ => MergeStrategy.first
    },



    unmanagedJars in Compile += {
      val jarFile =
        baseDirectory.value.getParentFile / "external-jars" / "gcore-interpreter-ggd-1.0-SNAPSHOT-jar-with-dependencies.jar"
      Attributed.blank(jarFile)
    },
    connectInput := true
  )

lazy val partitioningModule = (project in file("partitioningModule"))
  .settings(commonSettings)
  .settings(java11Settings)
  .settings(
    name := "partitioningModule",
    Compile / unmanagedResourceDirectories += (ThisBuild / baseDirectory).value / "conf",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core"   % sparkV3 % "provided",
      "org.apache.spark" %% "spark-sql"    % sparkV3 % "provided",
      "com.typesafe"      % "config"       % "1.4.2"
    ),

    assembly / mainClass := Some("partitioningModule.MainPartitioner"),
    assembly / assemblyMergeStrategy := {
      case x if x.endsWith("module-info.class")     => MergeStrategy.discard
      case x if x == "META-INF/MANIFEST.MF"         => MergeStrategy.discard
      case x if x.startsWith("META-INF/")           => MergeStrategy.discard
      case _                                        => MergeStrategy.first
    }
  )
  .dependsOn(dataparserModule, annotationModule)

lazy val root = (project in file("."))
  .settings(
    name := "ConstraintDrivenPGPartitioning",
    Compile / unmanagedResourceDirectories += (ThisBuild / baseDirectory).value / "conf",
    publish / skip := true
  )
  .aggregate(dataparserModule, annotationModule, shinerModule, partitioningModule)