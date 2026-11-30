name := "urgencenet-graphx"
version := "1.0"
scalaVersion := "2.12.18"   // Scala de Spark 3.5.3 (build 2.12)

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql"    % "3.5.3" % "provided",
  "org.apache.spark" %% "spark-graphx" % "3.5.3" % "provided"
)
