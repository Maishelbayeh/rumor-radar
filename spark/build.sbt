// Rumor Radar — Spark jobs (Scala). Versions match the local install: Spark 3.4.1 / Scala 2.12.17 / Java 17.
ThisBuild / scalaVersion := "2.12.17"
ThisBuild / organization := "edu.najah.bigdata"

val sparkVersion = "3.4.1"

lazy val root = (project in file("."))
  .settings(
    name := "rumor-radar",
    version := "0.1.0",
    libraryDependencies ++= Seq(
      "org.apache.spark"  %% "spark-sql"            % sparkVersion,  // DataFrames + Structured Streaming
      "org.apache.spark"  %% "spark-sql-kafka-0-10" % sparkVersion,  // read/write Kafka topics
      "org.apache.spark"  %% "spark-mllib"          % sparkVersion,  // MinHashLSH + LogisticRegression
      "org.mongodb.spark" %% "mongo-spark-connector" % "10.3.0"      // MongoDB Spark Connector
    ),
    // Run each job in its own JVM (needed by Spark) and open the Java 17 modules Spark uses.
    fork := true,
    run / connectInput := true,
    javaOptions ++= Seq(
      "-Xmx2g",
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
      "--add-opens=java.base/java.io=ALL-UNNAMED",
      "--add-opens=java.base/java.net=ALL-UNNAMED",
      "--add-opens=java.base/java.nio=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
      "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
    ),
    // run from the repo root so paths like data/samples/... work the same everywhere
    run / baseDirectory := (ThisBuild / baseDirectory).value / ".."
  )
