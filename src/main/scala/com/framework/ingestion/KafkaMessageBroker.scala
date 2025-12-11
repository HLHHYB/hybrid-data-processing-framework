package com.framework.ingestion

import org.apache.kafka.clients.consumer.{ConsumerConfig, ConsumerRecords, KafkaConsumer}
import org.apache.kafka.common.serialization.StringDeserializer
import com.typesafe.scalalogging.LazyLogging
import scala.collection.JavaConverters._
import scala.util.{Failure, Success, Try}
import java.time.Duration
import java.util.Properties
import java.util.concurrent.{ExecutorService, Executors}

/**
 * Kafka消息代理类，负责从Kafka集群消费消息
 * 
 * @param brokers Kafka broker地址列表
 * @param topic 订阅的topic名称
 * @param groupId 消费者组ID
 */
class KafkaMessageBroker(brokers: String, topic: String, groupId: String) extends LazyLogging {
  
  private var consumer: Option[KafkaConsumer[String, String]] = None
  private var executor: Option[ExecutorService] = None
  private var isRunning: Boolean = false
  
  /**
   * 初始化Kafka消费者
   */
  private def initializeConsumer(): KafkaConsumer[String, String] = {
    val props = new Properties()
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers)
    props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId)
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true")
    props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "1000")
    props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "30000")
    props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500")
    
    val kafkaConsumer = new KafkaConsumer[String, String](props)
    kafkaConsumer.subscribe(List(topic).asJava)
    
      // logger.info(s"Kafka消费者已初始化，连接到brokers: $brokers, 订阅topic: $topic, 消费者组: $groupId")
    kafkaConsumer
  }
  
  /**
   * 启动消费者，持续消费消息
   * 
   * @param handler 消息处理函数
   */
  def consume(handler: String => Unit): Unit = {
    if (isRunning) {
      // logger.warn("Kafka消费者已在运行中")
      return
    }
    
    Try {
      consumer = Some(initializeConsumer())
      executor = Some(Executors.newSingleThreadExecutor())
      isRunning = true
      
      val consumeTask = new Runnable {
        override def run(): Unit = {
          try {
            while (isRunning && consumer.isDefined) {
              val records: ConsumerRecords[String, String] = consumer.get.poll(Duration.ofMillis(1000))
              
              records.asScala.foreach { record =>
                try {
                  val message = record.value()
      // logger.debug(s"接收到消息: topic=${record.topic()}, partition=${record.partition()}, offset=${record.offset()}")
                  
                  // 调用消息处理函数
                  handler(message)
                  
                } catch {
                  case e: Exception =>
      // logger.error(s"处理消息时发生错误: ${e.getMessage}", e)
                    // 消息处理失败，但继续处理下一条消息
                }
              }
            }
          } catch {
            case e: InterruptedException =>
      // logger.info("Kafka消费者线程被中断")
              Thread.currentThread().interrupt()
            case e: Exception =>
      // logger.error(s"Kafka消费者发生异常: ${e.getMessage}", e)
              throw e
          } finally {
            cleanup()
          }
        }
      }
      
      executor.get.submit(consumeTask)
      // logger.info("Kafka消费者已启动")
      
    } match {
      case Success(_) => 
      // logger.info("Kafka消费者启动成功")
      case Failure(exception) =>
      // logger.error(s"启动Kafka消费者失败: ${exception.getMessage}", exception)
        cleanup()
        throw exception
    }
  }
  
  /**
   * 停止消费者
   */
  def stop(): Unit = {
      // logger.info("正在停止Kafka消费者...")
    isRunning = false
    cleanup()
      // logger.info("Kafka消费者已停止")
  }
  
  /**
   * 检查消费者是否正在运行
   */
  def isActive: Boolean = isRunning
  
  /**
   * 清理资源
   */
  private def cleanup(): Unit = {
    isRunning = false
    
    consumer.foreach { c =>
      try {
        c.close(Duration.ofSeconds(5))
      // logger.info("Kafka消费者已关闭")
      } catch {
        case e: Exception =>
      // logger.warn(s"关闭Kafka消费者时发生异常: ${e.getMessage}", e)
      }
    }
    consumer = None
    
    executor.foreach { exec =>
      try {
        exec.shutdown()
        if (!exec.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)) {
          exec.shutdownNow()
        }
      // logger.info("Kafka消费者线程池已关闭")
      } catch {
        case e: Exception =>
      // logger.warn(s"关闭线程池时发生异常: ${e.getMessage}", e)
      }
    }
    executor = None
  }
  
  /**
   * 获取消费者统计信息
   */
  def getMetrics: Map[String, Any] = {
    consumer.map { c =>
      Try {
        val metrics = c.metrics().asScala.toMap
        Map(
          "isRunning" -> isRunning,
          "topic" -> topic,
          "groupId" -> groupId,
          "brokers" -> brokers,
          "metricsCount" -> metrics.size
        )
      }.getOrElse(Map("isRunning" -> isRunning, "error" -> "无法获取指标"))
    }.getOrElse(Map("isRunning" -> false, "error" -> "消费者未初始化"))
  }
}

/**
 * KafkaMessageBroker伴生对象，提供工厂方法
 */
object KafkaMessageBroker extends LazyLogging {
  
  /**
   * 从配置创建KafkaMessageBroker实例
   */
  def fromConfig(config: com.typesafe.config.Config): KafkaMessageBroker = {
    val brokers = config.getString("kafka.consumer.bootstrap-servers")
    val groupId = config.getString("kafka.consumer.group-id")
    
      // logger.info(s"从配置创建KafkaMessageBroker: brokers=$brokers, groupId=$groupId")
    
    // topic需要在使用时指定，这里提供一个默认的工厂方法
    new KafkaMessageBroker(brokers, "", groupId)
  }
  
  /**
   * 创建指定topic的KafkaMessageBroker实例
   */
  def create(brokers: String, topic: String, groupId: String): KafkaMessageBroker = {
      // logger.info(s"创建KafkaMessageBroker: brokers=$brokers, topic=$topic, groupId=$groupId")
    new KafkaMessageBroker(brokers, topic, groupId)
  }
}