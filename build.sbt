import sbt._
import sbt.Keys._
import sbt.librarymanagement.Resolver

/***********************************
 * Root multi-project build.sbt
 ***********************************/

val scalaV       = "2.12.18"
val sparkV       = "3.4.1"
val circeV       = "0.14.7"
val scoptV       = "4.1.0"
val neo4jDriverV = "4.4.14"

ThisBuild / scalaVersion := scalaV
ThisBuild / organization := "pgpartitioner"
ThisBuild / version      := "0.1.0-SNAPSHOT"

ThisBuild / resolvers ++= Seq(
  Resolver.mavenCentral
)

lazy val commonSettings = Seq(
  scalacOptions ++= Seq(
    "-deprecation",
    "-feature",
    "-unchecked",
    "-encoding", "utf-8",
    "-Xfatal-warnings"
  ),
  libraryDependencies += "com.typesafe" % "config" % "1.4.3",
  Test / fork := true,
  Test / parallelExecution := false
)

// ==================================================
// PROJECT: utils  (shared helpers)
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
      "com.lihaoyi" %% "ujson"      % "3.2.0",
      "org.neo4j.driver" % "neo4j-java-driver" % neo4jDriverV,
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    )
  )

// ==================================================
// MODULE: dataparserModule
// ==================================================
lazy val dataparserModule = (project in file("dataparserModule"))
  .settings(commonSettings)
  .settings(
    name := "dataparserModule",
    libraryDependencies ++= Seq(
      "io.circe" %% "circe-core"    % circeV,
      "io.circe" %% "circe-generic" % circeV,
      "io.circe" %% "circe-parser"  % circeV,
      "com.github.scopt" %% "scopt" % scoptV,
      "com.lihaoyi" %% "ujson"      % "3.2.0",
      "org.neo4j.driver" % "neo4j-java-driver" % neo4jDriverV,
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    )
  )
  .dependsOn(utils)   // 👈 important

// ==================================================
// MODULE: annotationModule
// ==================================================
lazy val annotationModule = (project in file("annotationModule"))
  .settings(commonSettings)
  .settings(
    name := "annotationModule",
    libraryDependencies ++= Seq(
      "io.circe" %% "circe-core"    % circeV,
      "io.circe" %% "circe-generic" % circeV,
      "io.circe" %% "circe-parser"  % circeV,
      "com.github.scopt" %% "scopt" % scoptV,
      "org.neo4j.driver" % "neo4j-java-driver" % neo4jDriverV,
      "com.lihaoyi" %% "ujson"      % "3.2.0",
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    )
  )
  .dependsOn(utils)   // 👈 important

// ==================================================
// MODULE: exportModule
// ==================================================
lazy val exportModule = (project in file("exportModule"))
  .settings(commonSettings)
  .settings(
    name := "exportModule",
    libraryDependencies ++= Seq(
      "io.circe" %% "circe-core"    % circeV,
      "io.circe" %% "circe-generic" % circeV,
      "io.circe" %% "circe-parser"  % circeV,
      "com.github.scopt" %% "scopt" % scoptV,
      "com.lihaoyi" %% "ujson"      % "3.2.0",
      "org.neo4j.driver" % "neo4j-java-driver" % neo4jDriverV,
      "org.apache.spark" %% "spark-core" % sparkV,
      "org.apache.spark" %% "spark-sql"  % sparkV,
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    )
  )
  .dependsOn(utils) 

  lazy val validationModule = (project in file("validationModule"))
    .settings(commonSettings)
    .settings(
      name := "validationModule",
      libraryDependencies ++= Seq(
        "io.circe" %% "circe-core"    % circeV,
        "io.circe" %% "circe-generic" % circeV,
        "io.circe" %% "circe-parser"  % circeV,
        "com.github.scopt" %% "scopt" % scoptV,
        "com.lihaoyi" %% "ujson"      % "3.2.0",
        "org.neo4j.driver" % "neo4j-java-driver" % neo4jDriverV,
        "org.apache.spark" %% "spark-core" % sparkV,
        "org.apache.spark" %% "spark-sql"  % sparkV,
        "org.scalatest" %% "scalatest" % "3.2.19" % Test
      )
  )
  .dependsOn(utils)   

// ==================================================
// MODULE: pgpartitioner (pipeline)
// ==================================================
lazy val pgpartitioner = (project in file("pgpartitioner"))
  .settings(commonSettings)
  .settings(
    name := "pgpartitioner",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % sparkV % "provided",
      "org.apache.spark" %% "spark-sql"  % sparkV % "provided",
      "org.neo4j.driver" % "neo4j-java-driver" % neo4jDriverV,
      "io.circe" %% "circe-core"    % circeV,
      "io.circe" %% "circe-generic" % circeV,
      "io.circe" %% "circe-parser"  % circeV,
      "com.lihaoyi" %% "ujson"      % "3.2.0",
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),
    Compile / run / fork := true,
    javaOptions ++= Seq("-Xms1G", "-Xmx4G")
  )
  .dependsOn(dataparserModule, annotationModule, exportModule, validationModule, utils)

// ==================================================
// ROOT aggregator
// ==================================================
lazy val root = (project in file("."))
  .settings(
    name := "ConstraintDrivenPGPartitioning",
    Compile / unmanagedResourceDirectories += baseDirectory.value / "conf"
  )
  .aggregate(utils, dataparserModule, annotationModule, exportModule, validationModule, pgpartitioner)