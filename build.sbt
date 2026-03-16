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


// --------------------------------------------------
// 1. JAVA 11 SETTINGS (For modern modules)
// --------------------------------------------------
lazy val java11Settings = Seq(
  scalaVersion := scala212,
  javacOptions ++= Seq("-source", "11", "-target", "11"),
  scalacOptions += "-target:jvm-11"
)

// --------------------------------------------------
// 2. JAVA 8 SETTINGS (Specifically for shinerModule)
// --------------------------------------------------
lazy val java8Settings = Seq(
    scalaVersion := scala211,
    javacOptions ++= Seq("-source", "1.8", "-target", "1.8"),
    scalacOptions += "-target:jvm-1.8",
    
    fork := true,
    javaHome := Some(file("/usr/lib/jvm/java-8-openjdk-amd64")),

    // --- THE DEFINITIVE FIX FOR @.tmp ---
    // This tells sbt: "Don't use @ files. Use a temporary JAR for the classpath instead."
    shadingStrategy := ShadingStrategy.Flat, 
    Compile / run / forkOptions := {
      (Compile / run / forkOptions).value
        .withJavaHome(javaHome.value)
        .withRunJVMOptions(Vector("-Dsbt.launcher.arguments.file=false"))
    },
    // This is the specific key that kills the @.tmp behavior
    classLoaderLayeringStrategy := ClassLoaderLayeringStrategy.Flat,
    // -------------------------------------

    javaOptions ++= Seq(
      "-Xms2G",
      "-Xmx8G",
      "-Dspark.master=local[*]",
      "-Dsbt.launcher.arguments.file=false"
    )
)

// --------------------------------------------------
// 3. COMMON SETTINGS (General things for everyone)
// --------------------------------------------------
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
  .settings(java11Settings) // Apply Java 11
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
  .settings(java11Settings) // Apply Java 11
  .settings(name := "dataparserModule")
  .dependsOn(utils)

// ==================================================
// MODULE: annotationModule (2.12)
// ==================================================
lazy val annotationModule = (project in file("annotationModule"))
  .settings(commonSettings)
  .settings(java11Settings) // Apply Java 11
  .settings(name := "annotationModule")
  .dependsOn(utils)

// ==================================================
// MODULE: exportModule (2.12)
// ==================================================
lazy val exportModule = (project in file("exportModule"))
  .settings(commonSettings)
  .settings(java11Settings) // Apply Java 11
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
  .settings(commonSettings)
  .settings(java8Settings) // Apply Java 8 - NO JAVA 11 SETTINGS HERE
  .settings(
    name := "shinerModule",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % sparkV2,
      "org.apache.spark" %% "spark-sql"  % sparkV2,
      "com.typesafe"      % "config"     % "1.3.4",
      "com.lihaoyi"      %% "ujson"      % "0.7.1",
      "com.google.inject" % "guice"      % "4.0"
    ),

    Compile / unmanagedJars += {
      val base = (ThisBuild / baseDirectory).value
      val jarFile = base / "external-jars" / "gcore-interpreter-ggd-1.0-SNAPSHOT-jar-with-dependencies.jar"
      Attributed.blank(jarFile)
    },

    connectInput := true
  )

// ==================================================
// MODULE: pgpartitioner (PIPELINE WORLD - 2.12)
// ==================================================
lazy val pgpartitioner = (project in file("pgpartitioner"))
  .settings(commonSettings)
  .settings(java11Settings) // Apply Java 11
  .settings(
    name := "pgpartitioner",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % sparkV3,
      "org.apache.spark" %% "spark-sql"  % sparkV3
    ),
    Compile / run / fork := true
  )
  .dependsOn(dataparserModule, annotationModule, exportModule, utils)

// ==================================================
// ROOT aggregator
// ==================================================
lazy val root = (project in file("."))
  .settings(java11Settings)
  .settings(
    name := "ConstraintDrivenPGPartitioning",
    Compile / unmanagedResourceDirectories += baseDirectory.value / "conf"
  )
  .aggregate(utils, dataparserModule, annotationModule, exportModule, shinerModule, pgpartitioner)