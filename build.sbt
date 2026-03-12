import sbt._
import sbt.Keys._
import sbt.librarymanagement.Resolver
import sbt.StdoutOutput

/***********************************
 * Global Build Settings
 ***********************************/
val scala212     = "2.12.18"
val scala211     = "2.11.12" // Required for the Legacy Shiner JAR
val sparkV3      = "3.4.1"
val sparkV2      = "2.4.8"   // Required for Scala 2.11 compatibility
val circeV       = "0.14.7"
val scoptV       = "4.1.0"
val neo4jDriverV = "4.4.14"

ThisBuild / organization := "pgpartitioner"
ThisBuild / version      := "0.1.0-SNAPSHOT"

// Standard settings for modern 2.12 modules
lazy val commonSettings = Seq(
  scalaVersion := "2.12.18",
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
  Test / fork := true,
  Test / parallelExecution := false
)


ThisBuild / resolvers ++= Seq(
  Resolver.mavenCentral
)

// ==================================================
// PROJECT: utils (Shared Helpers - 2.12)
// ==================================================
lazy val utils = (project in file("utils"))
  .settings(commonSettings)
  .settings(
    name := "utils",
    libraryDependencies ++= Seq(
      "io.circe" %% "circe-core"    % circeV,
      "io.circe" %% "circe-generic" % circeV,
      "io.circe" %% "circe-parser"  % circeV,
      "com.github.scopt" %% "scopt" % scoptV,
      "com.lihaoyi" %% "ujson"      % "3.2.0"
    )
  )

// ==================================================
// MODULE: dataparserModule (2.12)
// ==================================================
lazy val dataparserModule = (project in file("dataparserModule"))
  .settings(commonSettings)
  .settings(name := "dataparserModule")
  .dependsOn(utils)

// ==================================================
// MODULE: annotationModule (2.12)
// ==================================================
lazy val annotationModule = (project in file("annotationModule"))
  .settings(commonSettings)
  .settings(name := "annotationModule")
  .dependsOn(utils)

// ==================================================
// MODULE: exportModule (2.12)
// ==================================================
lazy val exportModule = (project in file("exportModule"))
  .settings(commonSettings)
  .settings(
    name := "exportModule",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % sparkV3,
      "org.apache.spark" %% "spark-sql"  % sparkV3
    )
  )
  .dependsOn(utils)

// ==================================================
// MODULE: shinerModule (LEGACY WORLD - 2.11)
// ==================================================
lazy val shinerModule = (project in file("shinerModule"))
  .settings(
    name := "shinerModule",
    scalaVersion := scala211,
    
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % sparkV2,
      "org.apache.spark" %% "spark-sql"  % sparkV2,
      "com.typesafe"      % "config"     % "1.3.4",
      "com.lihaoyi"      %% "ujson"      % "0.7.1",
      "com.google.inject" % "guice"      % "4.0"
    ),

    // Link the external JAR
    Compile / unmanagedJars += {
      val base = (ThisBuild / baseDirectory).value
      val jarFile = base / "external-jars" / "gcore-interpreter-ggd-1.0-SNAPSHOT-jar-with-dependencies.jar"
      Attributed.blank(jarFile)
    },

    Compile / run / fork := true,

    // ADD THIS LINE TO FIX THE @.tmp ERROR:
    fork / javaOptions ++= Seq("-Dsbt.launcher.arguments.file=false"),
    
    javaHome := Some(file("/usr/lib/jvm/java-1.8.0-openjdk-amd64")),

    javaOptions += "-Dsbt.jdk.home=" + "/usr/lib/jvm/java-1.8.0-openjdk-amd64",
    javaOptions += "-Dsbt.launcher.arguments.file=false",

    // COMBINE ALL OPTIONS HERE
    javaOptions ++= Seq(
      "-Xms1G", 
      "-Xmx4G",
      "-Dspark.master=local[*]"
    )
  )

  // Note: No dependsOn(utils) here because utils is 2.12. 
  // shinerModule must be self-contained or use its own internal utils.

// ==================================================
// MODULE: pgpartitioner (PIPELINE WORLD - 2.12)
// ==================================================
lazy val pgpartitioner = (project in file("pgpartitioner"))
  .settings(commonSettings)
  .settings(
    name := "pgpartitioner",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % sparkV3,
      "org.apache.spark" %% "spark-sql"  % sparkV3
    ),
    Compile / run / fork := true
  )
  // DECOUPLED: dependsOn only the 2.12 modules.
  .dependsOn(dataparserModule, annotationModule, exportModule, utils)

// ==================================================
// ROOT aggregator
// ==================================================
lazy val root = (project in file("."))
  .settings(
    name := "ConstraintDrivenPGPartitioning",
    scalaVersion := scala212,
    Compile / unmanagedResourceDirectories += baseDirectory.value / "conf"
  )
  .aggregate(utils, dataparserModule, annotationModule, exportModule, shinerModule, pgpartitioner)