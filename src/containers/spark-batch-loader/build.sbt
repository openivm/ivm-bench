val sparkVersion  = sys.props.getOrElse("spark.version", "4.1.0")
val deltaVersion  = sys.props.getOrElse("delta.version", "4.2.0")
val hadoopVersion = sys.props.getOrElse("hadoop.version", "3.4.2")
val scalaVer      = sys.props.getOrElse("scala.version", "2.13.17")

val sparkMajor = sparkVersion.split('.')(0).toInt
val sparkLine  = sparkVersion.split('.').take(2).mkString(".")

// Delta 4 publishes one artifact per Spark line. The name omits the Scala suffix because %% appends it, giving delta-spark_4.1_2.13. Delta 3 uses delta-spark.
val deltaArtifact = if (sparkMajor >= 4) s"delta-spark_$sparkLine" else "delta-spark"

ThisBuild / scalaVersion := scalaVer
ThisBuild / version      := "0.1.0"

lazy val root = (project in file("."))
  .settings(
    name := "batch-loader",
    libraryDependencies ++= Seq(
      "org.apache.spark"  %% "spark-sql"    % sparkVersion,
      "io.delta"          %% deltaArtifact  % deltaVersion,
    ),
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "services", _*) => MergeStrategy.concat
      case PathList("META-INF", _*)             => MergeStrategy.discard
      case "reference.conf"                     => MergeStrategy.concat
      case _                                    => MergeStrategy.first
    },
    assembly / assemblyJarName := "batch-loader-assembly.jar",
  )
