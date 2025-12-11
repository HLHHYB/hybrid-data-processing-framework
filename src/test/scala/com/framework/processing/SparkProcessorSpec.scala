package com.framework.processing

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.BeforeAndAfterAll
import java.nio.file.{Files, Paths}

class SparkProcessorSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  var tempDir: java.nio.file.Path = _
  
  override def beforeAll(): Unit = {
    tempDir = Files.createTempDirectory("spark-test")
    
    val csvContent = 
      """name,age,city
        |Alice,25,New York
        |Bob,30,London
        |""".stripMargin
    Files.write(tempDir.resolve("test.csv"), csvContent.getBytes)
    
    val jsonContent = 
      """{"name": "Alice", "age": 25, "city": "New York"}
        |{"name": "Bob", "age": 30, "city": "London"}
        |""".stripMargin
    Files.write(tempDir.resolve("test.json"), jsonContent.getBytes)
  }

  override def afterAll(): Unit = {
    if (tempDir != null) {
      tempDir.toFile.listFiles().foreach(_.delete())
      tempDir.toFile.delete()
    }
  }

  "SparkProcessor" should "initialize correctly" in {
    val processor = new SparkProcessor("local[1]")
    
    processor.spark should not be null
    processor.spark.sparkContext.master should include("local")
    
    processor.stop()
  }

  it should "process CSV files without error" in {
    val processor = new SparkProcessor("local[1]")
    val csvPath = tempDir.resolve("test.csv").toString
    
    noException should be thrownBy processor.processBatch(csvPath, "csv")
    
    processor.stop()
  }

  it should "process JSON files without error" in {
    val processor = new SparkProcessor("local[1]")
    val jsonPath = tempDir.resolve("test.json").toString
    
    noException should be thrownBy processor.processBatch(jsonPath, "json")
    
    processor.stop()
  }

  it should "handle unsupported formats gracefully" in {
    val processor = new SparkProcessor("local[1]")
    val csvPath = tempDir.resolve("test.csv").toString
    
    an[IllegalArgumentException] should be thrownBy processor.processBatch(csvPath, "xml")
    
    processor.stop()
  }
}