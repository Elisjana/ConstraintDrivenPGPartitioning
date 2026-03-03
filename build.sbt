import sbt._
import sbt.Keys._
import sbt.librarymanagement.Resolver
import sbt.StdoutOutput

/***********************************
 * Root multi-project build.sbt
 ***********************************/

val scalaV       = "2.12.18"
//val sparkV       = "3.4.1"
val sparkV       = "2.4.6"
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
  //run / fork := true,                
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

  lazy val shinerModule = (project in file("shinerModule"))
    .settings(commonSettings)
    .settings(
      name := "shinerModule",

        // sHINER needs Java 8 specifically
        javacOptions ++= Seq("-source", "1.8", "-target", "1.8"),

        Compile / run / fork := true,
        
        // IMPORTANT: sHINER/Guice needs this for reflection
        javaOptions ++= Seq(
          "-Xms1G", 
          "-Xmx4G",
          // If you end up using Spark 3 with sHINER, you'll need these exports:
          //"--add-exports=java.base/sun.nio.ch=ALL-UNNAMED" 
        ),


      //Compile / run / mainClass := Some("shinerModule.Main"),
      Compile / run / fork := true,
      Compile / unmanagedResourceDirectories += baseDirectory.value / "conf",

      Compile / run / outputStrategy := Some(StdoutOutput),
      Compile / runMain / outputStrategy := Some(StdoutOutput),

      Compile / run / javaOptions += "-Dlog4j.configurationFile=log4j2.properties",



      libraryDependencies ++= Seq(
        "io.circe" %% "circe-core"    % circeV,
        "io.circe" %% "circe-generic" % circeV,
        "io.circe" %% "circe-parser"  % circeV,
        "com.github.scopt" %% "scopt" % scoptV,
        "com.lihaoyi" %% "ujson"      % "3.3.1",   
        "org.neo4j.driver" % "neo4j-java-driver" % neo4jDriverV,

        // ADD GUICE HERE
        "com.google.inject" % "guice" % "4.0",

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
  .dependsOn(dataparserModule, annotationModule, exportModule, shinerModule, utils)

// ==================================================
// ROOT aggregator
// ==================================================
lazy val root = (project in file("."))
  .settings(
    name := "ConstraintDrivenPGPartitioning",
    Compile / unmanagedResourceDirectories += baseDirectory.value / "conf"
  )
  .aggregate(utils, dataparserModule, annotationModule, exportModule, shinerModule, pgpartitioner)