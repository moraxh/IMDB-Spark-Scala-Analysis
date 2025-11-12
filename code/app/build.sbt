name := "imdb-project"
version := "0.1"
scalaVersion := "2.12.18"
logLevel := Level.Warn

libraryDependencies += "org.apache.spark" %% "spark-core" % "3.5.0"
libraryDependencies += "org.apache.spark" %% "spark-sql" % "3.5.0"

// Configurar la clase Main
Compile / mainClass := Some("Main")
Compile / run / mainClass := Some("Main")
