import sbt._
import sbt.Keys._
import sbt.librarymanagement.Resolver

/***********************************
 * Global Build Settings
 ***********************************/
val scala212     = "2.12.18"
val scala211     = "2.11.12"
val sparkV3      = "3.4.1"
val sparkV2      = "2.4.8"
val circeV       = "0.14.7"
val scoptV       = "4.1.0"
val neo4jDriverV = "4.4.12"

ThisBuild / organization := "pgpartitioner"
ThisBuild / version      := "0.1.0-SNAPSHOT"

ThisBuild / resolvers += Resolver.mavenCentral

// --------------------------------------------------
// JAVA 11 SETTINGS
// --------------------------------------------------
lazy val java11Settings = Seq(
  scalaVersion := scala212,
  javacOptions ++= Seq("-source", "11", "-target", "11"),
  scalacOptions += "-target:jvm-11",

  Compile / run / fork := true,
  Test / fork := true
)

// --------------------------------------------------
// JAVA 8 SETTINGS
// --------------------------------------------------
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

// --------------------------------------------------
// COMMON SETTINGS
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
  Test / parallelExecution := false
)

// ==================================================
// PROJECT: utils
// ==================================================
lazy val utils = (project in file("utils"))
  .settings(commonSettings)
  .settings(java11Settings)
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

lazy val dataparserModule = (project in file("dataparserModule"))
  .settings(commonSettings)
  .settings(java11Settings)
  .settings(name := "dataparserModule")
  .dependsOn(utils)

lazy val annotationModule = (project in file("annotationModule"))
  .settings(commonSettings)
  .settings(java11Settings)
  .settings(name := "annotationModule")
  .dependsOn(utils)

lazy val exportModule = (project in file("exportModule"))
  .settings(commonSettings)
  .settings(java11Settings)
  .settings(
    name := "exportModule",
    Compile / unmanagedResourceDirectories += (ThisBuild / baseDirectory).value / "conf",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % sparkV3,
      "org.apache.spark" %% "spark-sql"  % sparkV3
    )
   
  )
  .dependsOn(utils)


lazy val shinerModule = (project in file("shinerModule"))
  .settings(commonSettings)
  .settings(java8Settings)
  .settings(
    name := "shinerModule",
    Compile / unmanagedResourceDirectories += (ThisBuild / baseDirectory).value / "conf",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % sparkV2,
      "org.apache.spark" %% "spark-sql"  % sparkV2,
      "com.typesafe"      % "config"     % "1.3.4",
      "com.lihaoyi"      %% "ujson"      % "0.7.1",
      "com.google.inject" % "guice"      % "4.0"
    ),

    Compile / unmanagedJars += {
      val jarFile =
        baseDirectory.value.getParentFile / "external-jars" / "gcore-interpreter-ggd-1.0-SNAPSHOT-jar-with-dependencies.jar"
      Attributed.blank(jarFile)
    },
    connectInput := true
  )

lazy val pgpartitioner = (project in file("pgpartitioner"))
  .settings(commonSettings)
  .settings(java11Settings)
  .settings(
    name := "pgpartitioner",
    Compile / unmanagedResourceDirectories += (ThisBuild / baseDirectory).value / "conf",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % sparkV3,
      "org.apache.spark" %% "spark-sql"  % sparkV3
    )
  )
  .dependsOn(dataparserModule, annotationModule, exportModule, utils)

lazy val root = (project in file("."))
  .settings(
    name := "ConstraintDrivenPGPartitioning",
    //Compile / unmanagedResourceDirectories += baseDirectory.value / "conf",
    Compile / unmanagedResourceDirectories += (ThisBuild / baseDirectory).value / "conf",
    publish / skip := true
  )
  .aggregate(utils, dataparserModule, annotationModule, exportModule, shinerModule, pgpartitioner)