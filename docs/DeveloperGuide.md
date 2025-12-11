# Hybrid Data Processing Framework - Developer Guide

## Overview

This guide provides comprehensive information for developers working on the Hybrid Data Processing Framework. It covers the project structure, development practices, testing strategies, and guidelines for extending the framework.

## Project Structure

The framework follows a 5-layer architecture pattern, with each layer having distinct responsibilities:

```
src/main/scala/com/framework/
├── ingestion/          # Data Ingestion Layer
│   ├── package.scala
│   ├── KafkaMessageBroker.scala
│   ├── HDFSStorageInterface.scala
│   └── DataParser.scala
├── delegation/         # Task Delegation Layer
│   ├── package.scala
│   ├── RuleEngine.scala
│   └── WorkloadClassifier.scala
├── processing/         # Processing Engine Layer
│   ├── package.scala
│   ├── ProcessingEngine.scala
│   ├── SparkProcessor.scala
│   ├── FlinkProcessor.scala
│   └── EngineFactory.scala
├── exchange/           # Data Exchange Layer
│   ├── package.scala
│   ├── KafkaTopicsManager.scala
│   ├── HDFSCheckpointManager.scala
│   └── FormatConverter.scala
├── api/                # Application Interface Layer
│   ├── package.scala
│   ├── RestServer.scala
│   └── CommandLineInterface.scala
└── HybridFrameworkApp.scala
```

## Architecture Layers

### 1. Data Ingestion Layer (`com.framework.ingestion`)

**Responsibility**: Data collection and preprocessing from multiple sources.

**Key Components**:
- **KafkaMessageBroker**: Manages Kafka consumer connections and message processing
- **HDFSStorageInterface**: Provides HDFS read/write operations
- **DataParser**: Handles multiple data formats (JSON, CSV, Avro)

**Extension Points**:
```scala
// Adding a new data parser
object XMLParser extends DataParser {
  override def parse(data: String): Map[String, Any] = {
    // XML parsing implementation
  }
}

// Register new parser
DataParser.register("xml", XMLParser)
```

### 2. Task Delegation Layer (`com.framework.delegation`)

**Responsibility**: Intelligent decision-making for engine selection.

**Key Components**:
- **RuleEngine**: YAML-based rule evaluation system
- **WorkloadClassifier**: Analyzes data characteristics

**Adding New Rules**:
```yaml
# In rules.yaml
rules:
  - name: "Custom Rule"
    condition: "customMetric > threshold"
    action: "flink"
    priority: 2
```

**Custom Classifiers**:
```scala
class CustomWorkloadClassifier extends WorkloadClassifier {
  override def classify(inputPath: String): TaskCharacteristics = {
    // Custom classification logic
    TaskCharacteristics(
      dataSize = calculateSize(inputPath),
      latencyRequired = determineLatency(inputPath),
      isComplexTransform = analyzeComplexity(inputPath),
      urgency = assessUrgency(inputPath)
    )
  }
}
```

### 3. Processing Engine Layer (`com.framework.processing`)

**Responsibility**: Unified interface to heterogeneous processing engines.

**Key Interfaces**:
```scala
trait ProcessingEngine {
  def submit(inputPath: String, config: Map[String, String]): String
  def getStatus(jobId: String): String
  def stop(): Unit
}
```

**Adding New Engines**:
```scala
class CustomProcessor extends ProcessingEngine {
  override def submit(inputPath: String, config: Map[String, String]): String = {
    // Custom engine implementation
    val jobId = generateJobId()
    // Submit job to custom engine
    jobId
  }
  
  override def getStatus(jobId: String): String = {
    // Query job status from custom engine
  }
  
  override def stop(): Unit = {
    // Cleanup resources
  }
}

// Register in EngineFactory
object EngineFactory {
  def create(engineType: String): ProcessingEngine = {
    engineType.toLowerCase match {
      case "spark" => new SparkProcessorWrapper()
      case "flink" => new FlinkProcessorWrapper()
      case "custom" => new CustomProcessor()  // New engine
      case _ => throw new IllegalArgumentException(s"Unknown engine: $engineType")
    }
  }
}
```

## Development Environment Setup

### Prerequisites

1. **Install Java 8+**:
```bash
# Check Java version
java -version

# Install OpenJDK 8 (if needed)
brew install openjdk@8
```

2. **Install Scala and SBT**:
```bash
# Install Scala
brew install scala

# Install SBT
brew install sbt
```

3. **Setup IDE**:
   - IntelliJ IDEA with Scala plugin (recommended)
   - VS Code with Metals extension
   - Eclipse with Scala IDE

### Development Workflow

1. **Clone and Setup**:
```bash
git clone <repository-url>
cd hybrid-data-processing-framework
sbt compile
```

2. **Run Tests**:
```bash
# Unit tests
sbt test

# Integration tests
sbt it:test

# Performance tests
sbt "testOnly *PerformanceBenchmark*"
```

3. **Code Formatting**:
```bash
# Format code using scalafmt
sbt scalafmt

# Check formatting
sbt scalafmtCheck
```

## Code Style Guidelines

### Scala Best Practices

1. **Naming Conventions**:
   - Classes: `PascalCase`
   - Objects: `PascalCase`
   - Methods/Variables: `camelCase`
   - Constants: `UPPER_SNAKE_CASE`
   - Packages: `lowercase`

2. **Code Organization**:
```scala
// Good: Clear class structure
class SparkProcessor(config: SparkConfig) extends ProcessingEngine with Logging {
  
  // Private fields first
  private val sparkSession = createSparkSession(config)
  
  // Public methods
  override def submit(inputPath: String, config: Map[String, String]): String = {
    validateInput(inputPath)
    val jobId = generateJobId()
    executeJob(jobId, inputPath, config)
    jobId
  }
  
  // Private helper methods
  private def validateInput(path: String): Unit = {
    require(path.nonEmpty, "Input path cannot be empty")
  }
  
  private def generateJobId(): String = {
    s"spark-${System.currentTimeMillis()}"
  }
}
```

3. **Error Handling**:
```scala
// Use Try/Either for error handling
import scala.util.{Try, Success, Failure}

def processData(inputPath: String): Either[FrameworkError, ProcessingResult] = {
  Try {
    val data = readData(inputPath)
    transformData(data)
  } match {
    case Success(result) => Right(result)
    case Failure(exception) => Left(ProcessingError(exception.getMessage))
  }
}
```

4. **Configuration**:
```scala
// Use case classes for configuration
case class KafkaConfig(
  brokers: String,
  topics: Map[String, String],
  consumerConfig: Map[String, String] = Map.empty,
  producerConfig: Map[String, String] = Map.empty
)

// Load from config file
import com.typesafe.config.ConfigFactory

object ConfigLoader {
  def loadKafkaConfig(): KafkaConfig = {
    val config = ConfigFactory.load()
    KafkaConfig(
      brokers = config.getString("framework.kafka.brokers"),
      topics = loadTopics(config),
      consumerConfig = loadConsumerConfig(config),
      producerConfig = loadProducerConfig(config)
    )
  }
}
```

### Testing Guidelines

1. **Unit Testing Structure**:
```scala
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.mockito.Mockito._

class RuleEngineSpec extends AnyFlatSpec with Matchers {
  
  behavior of "RuleEngine"
  
  it should "select Spark for large files" in {
    // Given
    val ruleEngine = new RuleEngine("test-rules.yaml")
    val characteristics = TaskCharacteristics(
      dataSize = 2L * 1024 * 1024 * 1024, // 2GB
      latencyRequired = 3600,
      isComplexTransform = false,
      urgency = "medium"
    )
    
    // When
    val decision = ruleEngine.decide(characteristics)
    
    // Then
    decision shouldBe "spark"
  }
  
  it should "select Flink for low latency requirements" in {
    // Test implementation
  }
}
```

2. **Integration Testing**:
```scala
import org.scalatest.flatspec.AnyFlatSpec
import org.testcontainers.containers.KafkaContainer

class KafkaIntegrationSpec extends AnyFlatSpec {
  
  val kafkaContainer = new KafkaContainer("confluentinc/cp-kafka:latest")
  
  override def beforeAll(): Unit = {
    kafkaContainer.start()
  }
  
  override def afterAll(): Unit = {
    kafkaContainer.stop()
  }
  
  "KafkaMessageBroker" should "connect to Kafka and consume messages" in {
    val brokers = kafkaContainer.getBootstrapServers
    val broker = new KafkaMessageBroker(brokers, "test-topic", "test-group")
    
    // Test implementation
  }
}
```

3. **Mock Usage**:
```scala
import org.mockito.Mockito._
import org.mockito.ArgumentMatchers._

class ProcessingEngineFactorySpec extends AnyFlatSpec with MockitoSugar {
  
  "EngineFactory" should "create appropriate engine based on type" in {
    // Given
    val mockSparkProcessor = mock[SparkProcessor]
    when(mockSparkProcessor.submit(any[String], any[Map[String, String]]))
      .thenReturn("spark-job-123")
    
    // When
    val engine = EngineFactory.create("spark")
    
    // Then
    engine shouldBe a[SparkProcessor]
  }
}
```

## Adding New Features

### 1. Adding a New Data Format

**Step 1**: Create the parser
```scala
// In src/main/scala/com/framework/ingestion/
object ParquetParser extends DataParser {
  override def parse(data: String): Map[String, Any] = {
    // Parquet parsing implementation using Apache Parquet library
    import org.apache.parquet.hadoop.ParquetReader
    // Implementation details...
  }
}
```

**Step 2**: Register the parser
```scala
// In DataParser companion object
object DataParser {
  private val parsers = mutable.Map[String, DataParser](
    "json" -> JSONParser,
    "csv" -> CSVParser,
    "avro" -> AvroParser,
    "parquet" -> ParquetParser  // Add new parser
  )
}
```

**Step 3**: Add tests
```scala
class ParquetParserSpec extends AnyFlatSpec with Matchers {
  "ParquetParser" should "parse valid Parquet data" in {
    // Test implementation
  }
}
```

### 2. Adding a New Decision Rule

**Step 1**: Update rules.yaml
```yaml
rules:
  - name: "Memory Intensive Rule"
    description: "Tasks requiring high memory use Spark"
    condition: "memoryRequired > 8192"  # MB
    action: "spark"
    priority: 2
```

**Step 2**: Update TaskCharacteristics
```scala
case class TaskCharacteristics(
  dataSize: Long,
  latencyRequired: Int,
  isComplexTransform: Boolean,
  urgency: String,
  memoryRequired: Long  // Add new field
)
```

**Step 3**: Update WorkloadClassifier
```scala
class WorkloadClassifier {
  def classify(inputPath: String): TaskCharacteristics = {
    TaskCharacteristics(
      dataSize = calculateDataSize(inputPath),
      latencyRequired = estimateLatency(inputPath),
      isComplexTransform = analyzeComplexity(inputPath),
      urgency = determineUrgency(inputPath),
      memoryRequired = estimateMemoryRequirement(inputPath)  // New logic
    )
  }
}
```

### 3. Adding Performance Metrics

**Step 1**: Create metrics collector
```scala
trait MetricsCollector {
  def recordJobStart(jobId: String, engine: String): Unit
  def recordJobCompletion(jobId: String, duration: Long, recordsProcessed: Long): Unit
  def recordJobFailure(jobId: String, error: String): Unit
}

class PrometheusMetricsCollector extends MetricsCollector {
  // Prometheus integration
}
```

**Step 2**: Integrate with processing engines
```scala
class SparkProcessorWrapper(metricsCollector: MetricsCollector) extends ProcessingEngine {
  override def submit(inputPath: String, config: Map[String, String]): String = {
    val jobId = generateJobId()
    metricsCollector.recordJobStart(jobId, "spark")
    
    try {
      val result = sparkProcessor.process(inputPath, config)
      metricsCollector.recordJobCompletion(jobId, result.duration, result.recordCount)
      jobId
    } catch {
      case ex: Exception =>
        metricsCollector.recordJobFailure(jobId, ex.getMessage)
        throw ex
    }
  }
}
```

## Performance Optimization

### 1. Spark Optimization

```scala
object SparkOptimizer {
  def optimizeForBatchProcessing(spark: SparkSession): Unit = {
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    spark.conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
  }
  
  def optimizeForLargeFiles(spark: SparkSession, fileSize: Long): Unit = {
    val partitions = Math.max(200, (fileSize / (128 * 1024 * 1024)).toInt)
    spark.conf.set("spark.sql.shuffle.partitions", partitions.toString)
    spark.conf.set("spark.sql.files.maxPartitionBytes", "268435456") // 256MB
  }
}
```

### 2. Flink Optimization

```scala
object FlinkOptimizer {
  def optimizeForStreaming(env: StreamExecutionEnvironment): Unit = {
    env.enableCheckpointing(5000) // 5 seconds
    env.getCheckpointConfig.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE)
    env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 10000))
  }
  
  def optimizeForThroughput(env: StreamExecutionEnvironment): Unit = {
    env.setBufferTimeout(100) // 100ms buffer timeout
    env.getConfig.setLatencyTrackingInterval(5000) // 5 seconds
  }
}
```

## Debugging and Troubleshooting

### 1. Enable Debug Logging

```scala
// In application.conf
akka {
  loglevel = "DEBUG"
  stdout-loglevel = "DEBUG"
}

framework {
  logging {
    level = "DEBUG"
    appenders = ["console", "file"]
  }
}
```

### 2. Common Debug Scenarios

```scala
// Debug rule engine decisions
class RuleEngine(rulesFile: String) extends Logging {
  def decide(characteristics: TaskCharacteristics): String = {
    logger.debug(s"Evaluating characteristics: $characteristics")
    
    rules.foreach { rule =>
      logger.debug(s"Checking rule: ${rule.name}")
      if (evaluateCondition(rule.condition, characteristics)) {
        logger.info(s"Rule '${rule.name}' matched, selecting engine: ${rule.action}")
        return rule.action
      }
    }
    
    logger.warn("No rules matched, using default engine")
    "spark"
  }
}
```

### 3. Performance Profiling

```scala
// Add timing to critical paths
class TimedProcessingEngine(underlying: ProcessingEngine) extends ProcessingEngine {
  override def submit(inputPath: String, config: Map[String, String]): String = {
    val startTime = System.currentTimeMillis()
    
    try {
      val result = underlying.submit(inputPath, config)
      val duration = System.currentTimeMillis() - startTime
      logger.info(s"Job submission took ${duration}ms")
      result
    } catch {
      case ex: Exception =>
        val duration = System.currentTimeMillis() - startTime
        logger.error(s"Job submission failed after ${duration}ms", ex)
        throw ex
    }
  }
}
```

## Continuous Integration

### GitHub Actions Workflow

```yaml
# .github/workflows/ci.yml
name: CI

on:
  push:
    branches: [ main, develop ]
  pull_request:
    branches: [ main ]

jobs:
  test:
    runs-on: ubuntu-latest
    
    services:
      kafka:
        image: confluentinc/cp-kafka:latest
        env:
          KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
          KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      
      zookeeper:
        image: confluentinc/cp-zookeeper:latest
        env:
          ZOOKEEPER_CLIENT_PORT: 2181
    
    steps:
    - uses: actions/checkout@v3
    
    - name: Setup JDK 8
      uses: actions/setup-java@v3
      with:
        java-version: '8'
        distribution: 'temurin'
    
    - name: Cache SBT
      uses: actions/cache@v3
      with:
        path: |
          ~/.ivy2/cache
          ~/.sbt
        key: ${{ runner.os }}-sbt-${{ hashFiles('**/build.sbt') }}
    
    - name: Run tests
      run: sbt test
    
    - name: Run integration tests
      run: sbt it:test
```

This developer guide provides comprehensive information for contributing to and extending the Hybrid Data Processing Framework while maintaining code quality and consistency.