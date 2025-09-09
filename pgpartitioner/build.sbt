ThisBuild / scalaVersion := "2.12.19"

lazy val root = (project in file("."))
  .settings(
    name := "pgpartitioner",
    libraryDependencies += "org.scalatest" %% "scalatest" % "3.2.19" % Test
  )