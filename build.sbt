ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "2.12.18"

// 解决依赖冲突
ThisBuild / libraryDependencySchemes += "org.scala-lang.modules" %% "scala-parser-combinators" % VersionScheme.Always

lazy val root = (project in file("."))
  .settings(
    name := "hybrid-data-processing-framework",
    organization := "com.framework",
    
    libraryDependencies ++= Seq(
      // Spark Core and SQL (简化配置)
      "org.apache.spark" %% "spark-core" % "3.5.0",
      "org.apache.spark" %% "spark-sql" % "3.5.0",
      "org.apache.spark" %% "spark-launcher" % "3.5.0",
      
      // Flink Core and Streaming (暂时禁用 - 使用模拟实现)
      // "org.apache.flink" %% "flink-scala" % "1.17.1",
      // "org.apache.flink" %% "flink-streaming-scala" % "1.17.1",
      // "org.apache.flink" % "flink-clients" % "1.17.1",
      // "org.apache.flink" % "flink-runtime" % "1.17.1",
      
      // Kafka Client (简化配置)
      "org.apache.kafka" % "kafka-clients" % "3.6.0",
      
      // Hadoop Client (简化配置)
      "org.apache.hadoop" % "hadoop-client" % "3.3.4",
      
      // Akka HTTP
      "com.typesafe.akka" %% "akka-http" % "10.2.10",
      "com.typesafe.akka" %% "akka-http-spray-json" % "10.2.10",
      "com.typesafe.akka" %% "akka-actor-typed" % "2.6.20",
      "com.typesafe.akka" %% "akka-stream" % "2.6.20" excludeAll(
        ExclusionRule("org.slf4j", "slf4j-log4j12"),
        ExclusionRule("log4j", "log4j")
      ),
      
      // Configuration Management
      "com.typesafe" % "config" % "1.4.3",
      
      // Logging (Java 8 compatible versions)
      "ch.qos.logback" % "logback-classic" % "1.2.12",
      "com.typesafe.scala-logging" %% "scala-logging" % "3.9.5",
      
      // YAML Processing
      "org.yaml" % "snakeyaml" % "2.2",
      
      // Command Line Parsing
      "com.github.scopt" %% "scopt" % "4.1.0",
      
      // Testing
      "org.scalatest" %% "scalatest" % "3.2.17" % Test,
      "org.mockito" % "mockito-core" % "5.7.0" % Test,
      "com.typesafe.akka" %% "akka-http-testkit" % "10.2.10" % Test,
      
      // Performance Testing
      "org.openjdk.jmh" % "jmh-core" % "1.37" % Test,
      "org.openjdk.jmh" % "jmh-generator-annprocess" % "1.37" % Test
    ),
    
    // Resolvers
    resolvers ++= Seq(
      "Apache Development Snapshot Repository" at "https://repository.apache.org/content/repositories/snapshots/",
      Resolver.mavenLocal
    ),
    
    // Compiler options
    scalacOptions ++= Seq(
      "-deprecation",
      "-feature",
      "-unchecked",
      "-Xlog-reflective-calls",
      "-Xlint"
    ),
    
    // Runtime options
    fork := true,
    javaOptions ++= Seq(
      "-Xmx2G",
      "-XX:+UseG1GC"
    ),
    
    // Assembly settings for fat JAR
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", xs @ _*) => MergeStrategy.discard
      case PathList("reference.conf") => MergeStrategy.concat
      case _ => MergeStrategy.first
    }
  )
