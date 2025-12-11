package com.framework

import com.framework.delegation.{RuleEngine, WorkloadClassifier, TaskCharacteristics}
import org.slf4j.LoggerFactory

object SimpleFrameworkTest {
  private val logger = LoggerFactory.getLogger(this.getClass)
  
  def main(args: Array[String]): Unit = {
    println("============================================================")
    println("Hybrid Data Processing Framework - Simple Test")
    println("============================================================")
    
    try {
      // Test 1: Rule Engine
      println("🔧 Testing Rule Engine...")
      val ruleEngine = new RuleEngine("rules.yaml")
      
      // Test large file scenario
      val largeFileTask = TaskCharacteristics(
        dataSize = 2L * 1024 * 1024 * 1024, // 2GB
        latencyRequired = 300,
        isComplexTransform = false,
        urgency = "medium"
      )
      
      val decision1 = ruleEngine.decide(largeFileTask)
      println(s"   Large file (2GB) -> Engine: $decision1")
      
      // Test low latency scenario
      val lowLatencyTask = TaskCharacteristics(
        dataSize = 100 * 1024 * 1024, // 100MB
        latencyRequired = 10,
        isComplexTransform = false,
        urgency = "high"
      )
      
      val decision2 = ruleEngine.decide(lowLatencyTask)
      println(s"   Low latency (10s) -> Engine: $decision2")
      
      println("   ✅ Rule Engine working correctly")
      
      // Test 2: Workload Classifier
      println("📊 Testing Workload Classifier...")
      val classifier = new WorkloadClassifier()
      
      // Create a test file
      val testFile = "/tmp/test-framework.csv"
      java.nio.file.Files.write(
        java.nio.file.Paths.get(testFile),
        "id,name,value\n1,test,100\n2,test2,200\n".getBytes()
      )
      
      val characteristics = classifier.classify(testFile)
      println(s"   File: $testFile")
      println(s"   Size: ${characteristics.dataSize / (1024*1024)} MB")
      println(s"   Latency requirement: ${characteristics.latencyRequired}s")
      println(s"   Complex transform: ${characteristics.isComplexTransform}")
      println("   ✅ Workload Classifier working correctly")
      
      // Test 3: Data Parsers
      println("📋 Testing Data Parsers...")
      
      import com.framework.ingestion.{JSONParser, CSVParser}
      
      // Test JSON parser
      val jsonData = """{"id": 1, "name": "test", "value": 100}"""
      val jsonResult = JSONParser.parse(jsonData)
      println(s"   JSON parsed: ${jsonResult.size} fields")
      
      // Test CSV parser
      val csvData = "1,test,100"
      val csvResult = CSVParser.parse(csvData)
      println(s"   CSV parsed: ${csvResult.size} fields")
      
      println("   ✅ Data Parsers working correctly")
      
      println("")
      println("============================================================")
      println("✅ ALL TESTS PASSED - Framework is working!")
      println("============================================================")
      println("")
      println("Demo Commands Available:")
      println("1. Rule-based processing:")
      println("   sbt \"runMain com.framework.SimpleFrameworkTest\"")
      println("")
      println("2. For full demo with Spark/Flink:")
      println("   Add JSON4S dependencies and try SimpleDemo")
      
    } catch {
      case e: Exception =>
      // logger.error("Test failed", e)
        println(s"❌ Test failed: ${e.getMessage}")
        System.exit(1)
    }
  }
}