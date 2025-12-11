package com.framework.ingestion

import com.typesafe.config.ConfigFactory
import com.typesafe.scalalogging.LazyLogging
import scala.concurrent.{Future, ExecutionContext}
import scala.util.{Try, Success, Failure}

/**
 * 数据摄取层示例应用
 * 演示如何使用KafkaMessageBroker、HDFSStorageInterface和DataParser
 */
object DataIngestionExample extends App with LazyLogging {
  
  implicit val ec: ExecutionContext = ExecutionContext.global
  
  // 加载配置
  val config = ConfigFactory.load()
  
      // logger.info("=== 混合数据处理框架 - 数据摄取层演示 ===")
  
  // 演示JSON解析器
  demonstrateJSONParser()
  
  // 演示CSV解析器
  demonstrateCSVParser()
  
  // 演示Avro解析器
  demonstrateAvroParser()
  
  // 演示自动格式检测
  demonstrateAutoFormatDetection()
  
  // 演示HDFS接口（如果HDFS可用）
  demonstrateHDFSInterface()
  
  // 演示Kafka消费者（如果Kafka可用）
  demonstrateKafkaConsumer()
  
  /**
   * 演示JSON解析功能
   */
  def demonstrateJSONParser(): Unit = {
      // logger.info("--- JSON解析器演示 ---")
    
    val jsonData = """
      {
        "id": 12345,
        "name": "张三",
        "age": 30,
        "active": true,
        "balance": 1234.56,
        "tags": ["VIP", "Gold"],
        "address": {
          "city": "北京",
          "district": "朝阳区"
        }
      }
    """
    
    Try {
      val result = JSONParser.parse(jsonData)
      // logger.info(s"JSON解析结果: $result")
      
      // 演示JSON数组解析
      val jsonArrayData = """
        [
          {"id": 1, "name": "用户1"},
          {"id": 2, "name": "用户2"}
        ]
      """
      
      val arrayResult = JSONParser.parseArray(jsonArrayData)
      // logger.info(s"JSON数组解析结果: $arrayResult")
      
    } match {
      case Success(_) => logger.info("JSON解析演示完成")
      case Failure(exception) => logger.error("JSON解析演示失败", exception)
    }
  }
  
  /**
   * 演示CSV解析功能
   */
  def demonstrateCSVParser(): Unit = {
      // logger.info("--- CSV解析器演示 ---")
    
    val csvData = """
      id,name,age,city
      1,"李四",25,"上海"
      2,"王五",28,"深圳"
      3,"赵六",32,"广州"
    """.trim
    
    Try {
      val result = CSVParser.parse(csvData)
      // logger.info(s"CSV解析结果（第一行）: $result")
      
      val listResult = CSVParser.parseToList(csvData)
      // logger.info(s"CSV解析结果（所有行）: $listResult")
      
    } match {
      case Success(_) => logger.info("CSV解析演示完成")
      case Failure(exception) => logger.error("CSV解析演示失败", exception)
    }
  }
  
  /**
   * 演示Avro解析功能
   */
  def demonstrateAvroParser(): Unit = {
      // logger.info("--- Avro解析器演示 ---")
    
    // 模拟Avro数据（JSON格式）
    val avroData = """
      {
        "type": "record",
        "name": "User",
        "fields": [
          {"name": "id", "type": "int", "value": 101},
          {"name": "email", "type": "string", "value": "test@example.com"},
          {"name": "timestamp", "type": "long", "value": 1637849472000}
        ]
      }
    """
    
    Try {
      val result = AvroParser.parse(avroData)
      // logger.info(s"Avro解析结果: $result")
      
    } match {
      case Success(_) => logger.info("Avro解析演示完成")
      case Failure(exception) => logger.error("Avro解析演示失败", exception)
    }
  }
  
  /**
   * 演示自动格式检测
   */
  def demonstrateAutoFormatDetection(): Unit = {
      // logger.info("--- 自动格式检测演示 ---")
    
    val testData = List(
      """{"name": "JSON格式", "type": "json"}""",
      """name,type\n"CSV格式","csv"""",
      """name=Avro格式\ntype=avro"""
    )
    
    testData.foreach { data =>
      Try {
        val parser = DataParserFactory.detectAndGetParser(data)
        val result = parser.parse(data)
      // logger.info(s"检测到格式: ${parser.parserType}, 解析结果: $result")
        
      } match {
        case Success(_) =>
        case Failure(exception) => logger.error(s"自动格式检测失败: ${exception.getMessage}")
      }
    }
    
      // logger.info("自动格式检测演示完成")
  }
  
  /**
   * 演示HDFS接口功能
   */
  def demonstrateHDFSInterface(): Unit = {
      // logger.info("--- HDFS接口演示 ---")
    
    Try {
      val hdfsInterface = HDFSStorageInterface.fromConfig(config)
      
      // 测试连接状态
      val isConnected = hdfsInterface.isConnected
      // logger.info(s"HDFS连接状态: $isConnected")
      
      if (isConnected) {
        // 测试目录列表
        val testDir = config.getString("hdfs.batch-paths.input")
        val exists = hdfsInterface.exists(testDir)
      // logger.info(s"测试目录存在性: $testDir -> $exists")
        
        if (exists) {
          val files = hdfsInterface.listFiles(testDir)
      // logger.info(s"目录文件列表: $files")
        }
      }
      
      hdfsInterface.close()
      
    } match {
      case Success(_) => logger.info("HDFS接口演示完成")
      case Failure(exception) => logger.warn(s"HDFS接口演示跳过（HDFS不可用）: ${exception.getMessage}")
    }
  }
  
  /**
   * 演示Kafka消费者功能
   */
  def demonstrateKafkaConsumer(): Unit = {
      // logger.info("--- Kafka消费者演示 ---")
    
    Try {
      val brokers = config.getString("kafka.consumer.bootstrap-servers")
      val groupId = config.getString("kafka.consumer.group-id")
      val topic = config.getString("kafka.topics.data-input")
      
      val kafkaBroker = new KafkaMessageBroker(brokers, topic, s"$groupId-demo")
      
      // logger.info(s"创建Kafka消费者: brokers=$brokers, topic=$topic, groupId=$groupId-demo")
      
      // 定义消息处理器
      val messageHandler: String => Unit = { message =>
      // logger.info(s"接收到Kafka消息: $message")
        
        // 尝试自动解析消息格式
        Try {
          val parser = DataParserFactory.detectAndGetParser(message)
          val parsed = parser.parse(message)
      // logger.info(s"消息解析结果 (${parser.parserType}): $parsed")
        } match {
          case Success(_) =>
          case Failure(exception) => 
      // logger.warn(s"消息解析失败: ${exception.getMessage}")
        }
      }
      
      // 启动消费者（异步）
      Future {
        kafkaBroker.consume(messageHandler)
      }
      
      // logger.info("Kafka消费者已启动（异步运行）")
      
      // 等待一小段时间展示功能
      Thread.sleep(2000)
      
      // 停止消费者
      kafkaBroker.stop()
      // logger.info("Kafka消费者已停止")
      
    } match {
      case Success(_) => logger.info("Kafka消费者演示完成")
      case Failure(exception) => logger.warn(s"Kafka消费者演示跳过（Kafka不可用）: ${exception.getMessage}")
    }
  }
}