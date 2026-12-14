val sparkVersion  = sys.props.getOrElse("spark.version", "4.1.0")
val deltaVersion  = sys.props.getOrElse("delta.version", "4.2.0")
val hadoopVersion = sys.props.getOrElse("hadoop.version", "3.4.2")
val scalaVer      = sys.props.getOrElse("scala.version", "2.13.17")

val sparkMajor  = sparkVersion.split('.')(0).toInt
val sparkMinor  = sparkVersion.split('.')(1).toInt
val hadoopMajor = hadoopVersion.split('.')(0).toInt
val hadoopMinor = hadoopVersion.split('.')(1).toInt
val sparkLine   = s"$sparkMajor.$sparkMinor"

// Delta 4 publishes one artifact per Spark line. The name omits the Scala suffix because %% appends it, giving delta-spark_4.1_2.13. Delta 3 uses delta-spark.
val deltaArtifact  = if (sparkMajor >= 4) s"delta-spark_$sparkLine" else "delta-spark"
val icebergVersion = sys.props.getOrElse("iceberg.version", if (sparkMajor >= 4) "1.11.0" else "1.10.1")

ThisBuild / scalaVersion := scalaVer
ThisBuild / version      := "0.1.0"

lazy val root = (project in file("."))
  .settings(
    name := "datagen",
    libraryDependencies ++= Seq(
      "org.apache.spark"  %% "spark-sql"    % sparkVersion,
      "io.delta"          %% deltaArtifact  % deltaVersion,
      "org.apache.iceberg" %% s"iceberg-spark-runtime-$sparkLine" % icebergVersion,
      "org.apache.hadoop" % "hadoop-aws" % hadoopVersion,
      "org.scalatest"     %% "scalatest"    % "3.2.19" % Test,
    ) ++
      // Spark 4 reads XML natively; spark-xml would register a second "xml" source.
      (if (sparkMajor < 4) Seq("com.databricks" %% "spark-xml" % "0.18.0") else Nil) ++
      // hadoop-aws 3.4+ moved to AWS SDK v2, but the Iceberg manifest code uses SDK v1.
      (if (hadoopMajor > 3 || hadoopMinor >= 4) Seq("com.amazonaws" % "aws-java-sdk-s3" % "1.12.262") else Nil),
    Test / fork := true,
    Test / javaOptions += "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "services", _*) => MergeStrategy.concat
      case PathList("META-INF", _*)             => MergeStrategy.discard
      case "reference.conf"                     => MergeStrategy.concat
      case _                                    => MergeStrategy.first
    },
    assembly / assemblyJarName := "datagen-assembly.jar",
  )
