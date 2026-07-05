import sbt.Keys.{libraryDependencies, scalaVersion, version}

lazy val root = (project in file(".")).
  settings(
    name := "CSE512-Hotspot-Analysis-Template",

    version := "0.1.0",

    // Aligned to the default Scala binary version used by Apache Spark 3.4.x
    scalaVersion := "2.12.18",

    organization  := "org.datasyslab",

    publishMavenStyle := true,

    mainClass := Some("cse512.Entrance")
  )

libraryDependencies ++= Seq(
  // Core Spark 3.4.1 components marked as 'provided' for runtime cluster execution
  "org.apache.spark" %% "spark-core" % "3.4.1" % "provided",
  "org.apache.spark" %% "spark-sql" % "3.4.1" % "provided",

  // Modern ScalaTest compatible with Scala 2.12 and Spark 3.4
  "org.scalatest" %% "scalatest" % "3.2.15" % "test",

  // Modern Specs2 components aligned to Scala 2.12 ecosystem
  "org.specs2" %% "specs2-core" % "4.19.2" % "test",
  "org.specs2" %% "specs2-junit" % "4.19.2" % "test"
)