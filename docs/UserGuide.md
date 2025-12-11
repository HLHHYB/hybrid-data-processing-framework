# Hybrid Data Processing Framework - User Guide

## Table of Contents
1. [Installation](#installation)
2. [Configuration](#configuration)
3. [Usage Examples](#usage-examples)
4. [CLI Usage](#cli-usage)
5. [REST API Usage](#rest-api-usage)
6. [Scenario Examples](#scenario-examples)
7. [Troubleshooting](#troubleshooting)

## Installation

### Prerequisites

Ensure you have the following installed:
- Java 8 or higher
- Scala 2.12.18
- SBT 1.9.7
- Docker and Docker Compose (for infrastructure)

### Step 1: Clone the Repository

```bash
git clone <repository-url>
cd hybrid-data-processing-framework
```

### Step 2: Start Infrastructure Services

```bash
# Start Kafka, Zookeeper, and HDFS using Docker Compose
docker-compose up -d

# Verify services are running
docker-compose ps
```

### Step 3: Build the Project

```bash
# Compile the project
sbt compile

# Run tests (optional)
sbt test

# Create executable JAR
sbt assembly
```

### Step 4: Verify Installation

```bash
# Test CLI
sbt "run --help"

# Test REST API (in another terminal)
sbt "runMain com.framework.api.RestServer" &
curl http://localhost:8080/health
```

## Configuration

### Application Configuration (`src/main/resources/application.conf`)

The main configuration file controls all framework components:

```hocon
framework {
  # Kafka Configuration
  kafka {
    brokers = "localhost:9092"
    topics {
      input = "input-data"
      output = "processed-results"
      errors = "error-events"
    }
    consumer {
      group-id = "hybrid-framework"
      auto-offset-reset = "earliest"
    }
    producer {
      acks = "all"
      retries = 3
    }
  }
  
  # HDFS Configuration
  hdfs {
    uri = "hdfs://localhost:9000"
    base-path = "/framework"
    checkpoint-dir = "/framework/checkpoints"
    input-dir = "/framework/input"
    output-dir = "/framework/output"
  }
  
  # Spark Configuration
  spark {
    master = "local[*]"
    app-name = "HybridFramework-Spark"
    sql.adaptive.enabled = true
    sql.adaptive.coalescePartitions.enabled = true
    serializer = "org.apache.spark.serializer.KryoSerializer"
  }
  
  # Flink Configuration
  flink {
    parallelism = 4
    checkpoint {
      interval = 5000
      timeout = 60000
      mode = "EXACTLY_ONCE"
    }
    restart-strategy = "fixed-delay"
    restart-attempts = 3
  }
  
  # API Configuration
  api {
    host = "0.0.0.0"
    port = 8080
    timeout = 30 seconds
  }
}
```

### Rule Configuration (`src/main/resources/rules.yaml`)

Define decision rules for engine selection based on research Table 8:

```yaml
rules:
  # Rule 1: Large files use Spark for better throughput
  - name: "Large File Rule"
    description: "Files larger than 1GB should use Spark"
    condition: "dataSize > 1073741824"  # 1GB in bytes
    action: "spark"
    priority: 1
    
  # Rule 2: Low latency requirements use Flink
  - name: "Low Latency Rule"
    description: "Real-time processing requirements"
    condition: "latencyRequired < 30"  # seconds
    action: "flink"
    priority: 2
    
  # Rule 3: Complex transformations use Spark
  - name: "Complex Processing Rule"
    description: "Complex analytics and transformations"
    condition: "isComplexTransform = true"
    action: "spark"
    priority: 3
    
  # Rule 4: Resource-based delegation
  - name: "Resource Availability Rule"
    description: "Use alternative when primary is busy"
    condition: "sparkClusterBusy = true AND urgency = 'low'"
    action: "flink"
    priority: 4
    
  # Default fallback rule
  - name: "Default Rule"
    description: "Default to Spark for batch processing"
    condition: "true"
    action: "spark"
    priority: 5
```

## Usage Examples

### Basic Data Processing

#### Example 1: Processing a Large CSV File

```bash
# Using CLI
sbt "run --input /data/large-sales.csv --format csv --type auto"

# The system will:
# 1. Analyze file size (e.g., 2GB)
# 2. Apply "Large File Rule"
# 3. Select Spark engine
# 4. Process the data
# 5. Output results
```

#### Example 2: Real-time Stream Processing

```bash
# Using CLI for Kafka stream
sbt "run --input kafka://user-events --format json --type stream"

# The system will:
# 1. Detect streaming input
# 2. Apply "Low Latency Rule"
# 3. Select Flink engine
# 4. Process real-time events
```

This comprehensive user guide provides step-by-step instructions for installing, configuring, and effectively using the Hybrid Data Processing Framework.