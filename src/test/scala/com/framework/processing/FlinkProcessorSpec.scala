package com.framework.processing

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class FlinkProcessorSpec extends AnyFlatSpec with Matchers {

  "FlinkProcessor" should "initialize StreamExecutionEnvironment correctly" in {
    val processor = new FlinkProcessor()
    
    processor.env should not be null
    processor.env.getParallelism should be > 0
  }

  it should "validate Kafka topic name format" in {
    val validTopics = List("test-topic", "test_topic", "testtopic")
    val invalidTopics = List("test topic", "test/topic", "test@topic")
    
    validTopics.foreach { topic =>
      topic should fullyMatch regex "[a-zA-Z0-9\\._\\-]+"
    }
    
    invalidTopics.foreach { topic =>
      topic should not (fullyMatch regex "[a-zA-Z0-9\\._\\-]+")
    }
  }

  it should "handle JSON message parsing" in {
    val jsonMessage = """{"name": "Alice", "age": 25}"""
    
    import org.json4s._
    import org.json4s.jackson.JsonMethods._
    implicit val formats: DefaultFormats.type = DefaultFormats
    
    val parsed = parse(jsonMessage)
    val name = (parsed \ "name").extract[String]
    val age = (parsed \ "age").extract[Int]
    
    name shouldBe "Alice"
    age shouldBe 25
  }

  it should "handle environment configuration" in {
    val processor = new FlinkProcessor()
    
    processor.env.setParallelism(2)
    processor.env.getParallelism shouldBe 2
  }
}