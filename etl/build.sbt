ThisBuild / scalaVersion := "2.12.18"
ThisBuild / version      := "6.0.0"

lazy val root = (project in file("."))
  .settings(
    name := "tv-etl-pipeline",
    libraryDependencies ++= Seq(
      "org.apache.spark"  %% "spark-core"          % "3.5.0",
      "org.apache.spark"  %% "spark-sql"           % "3.5.0",
      "org.apache.hadoop" %  "hadoop-aws"          % "3.3.4",
      "com.amazonaws"     %  "aws-java-sdk-bundle" % "1.12.262",
      "org.postgresql"    %  "postgresql"          % "42.7.3"
    ),
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", xs @ _*) => MergeStrategy.discard
      case "reference.conf"              => MergeStrategy.concat
      case _                             => MergeStrategy.first
    }
  )