lazy val pekkoVersion = "1.1.3"

ThisBuild / scalaVersion := "2.13.15"

lazy val root = (project in file("."))
  .settings(
    name := "pekko-patterns-demo",
    libraryDependencies ++= Seq(
      "org.apache.pekko" %% "pekko-actor-typed"       % pekkoVersion,
      "org.apache.pekko" %% "pekko-stream"            % pekkoVersion,
      "org.apache.pekko" %% "pekko-connectors-kafka"  % "1.1.0",
      "org.apache.kafka"  % "kafka-clients"           % "3.9.0",
      "io.apicurio"       % "apicurio-registry-avro-serde-kafka" % "3.0.4",
      "org.apache.avro"   % "avro"                    % "1.11.3",
      "ch.qos.logback"    % "logback-classic"          % "1.2.11"
    ),
    assembly / assemblyJarName := "pekko-patterns.jar",
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "services", xs @ _*) => MergeStrategy.concat
      case PathList("META-INF", "vertx", xs @ _*)    => MergeStrategy.first
      case PathList("META-INF", xs @ _*)             => MergeStrategy.discard
      case "reference.conf"                          => MergeStrategy.concat
      case _                                         => MergeStrategy.first
    },
    assembly / mainClass := Some("demo.Main")
  )
