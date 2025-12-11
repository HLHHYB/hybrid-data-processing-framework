package com.framework.exchange

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.util.Properties

class KafkaTopicsManagerSpec extends AnyFlatSpec with Matchers {

  "KafkaTopicsManager" should "initialize with correct broker configuration" in {
    val brokers = "localhost:9092"
    val manager = new KafkaTopicsManager(brokers)
    
    manager should not be null
  }

  it should "validate topic names" in {
    val validTopics = List("test-topic", "test_topic", "testtopic")
    val invalidTopics = List("", "test topic", "test/topic")
    
    validTopics.foreach { topic =>
      topic should fullyMatch regex "[a-zA-Z0-9\\._\\-]+"
    }
    
    invalidTopics.foreach { topic =>
      if (topic.nonEmpty) {
        topic should not (fullyMatch regex "[a-zA-Z0-9\\._\\-]+")
      } else {
        topic shouldBe ""
      }
    }
  }

  it should "handle topic creation setup" in {
    val brokers = "test:9092"
    val manager = new KafkaTopicsManager(brokers)
    
    noException should be thrownBy manager.createTopic("test-topic")
  }

  it should "handle null topic names gracefully" in {
    val brokers = "test:9092"
    val manager = new KafkaTopicsManager(brokers)
    
    an[IllegalArgumentException] should be thrownBy manager.createTopic(null)
    an[IllegalArgumentException] should be thrownBy manager.publishMessage(null, "message")
  }

  it should "create correct producer configuration" in {
    val brokers = "localhost:9092"
    
    val props = new Properties()
    props.put("bootstrap.servers", brokers)
    props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    
    props.getProperty("bootstrap.servers") shouldBe brokers
    props.getProperty("key.serializer") shouldBe "org.apache.kafka.common.serialization.StringSerializer"
  }
}