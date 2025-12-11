package com.framework.exchange

import com.typesafe.scalalogging.LazyLogging
import org.apache.kafka.clients.admin._
import org.apache.kafka.clients.consumer.{ConsumerConfig, ConsumerRecords, KafkaConsumer}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.{StringDeserializer, StringSerializer}
import scala.collection.JavaConverters._
import scala.util.{Try, Success, Failure}
import java.time.Duration
import java.util.Properties
import java.util.concurrent.ExecutionException

/**
 * Kafka主题管理器
 * 负责在Spark和Flink之间通过Kafka进行数据交换
 * 
 * 功能：
 * - 创建和管理Kafka topics
 * - Spark写入结果到Kafka  
 * - Flink从Kafka读取数据
 * - 主题元数据管理
 * 
 * @param brokers Kafka broker地址列表 (例如: "localhost:9092")
 */
class KafkaTopicsManager(brokers: String) extends LazyLogging {
  
  private val adminClient: AdminClient = createAdminClient()
  private val producer: KafkaProducer[String, String] = createProducer()
  
  /**
   * 创建Kafka主题
   * 
   * @param topic 主题名称
   * @param partitions 分区数，默认为3
   * @param replicationFactor 复制因子，默认为1
   * @return 创建成功返回true，否则返回false
   */
  def createTopic(topic: String, partitions: Int = 3, replicationFactor: Short = 1): Boolean = {
    try {
      // logger.info(s"正在创建Kafka主题: $topic (分区: $partitions, 副本: $replicationFactor)")
      
      // 检查主题是否已存在
      if (topicExists(topic)) {
      // logger.warn(s"主题 $topic 已存在，跳过创建")
        return true
      }
      
      val newTopic = new NewTopic(topic, partitions, replicationFactor)
      val createTopicsResult = adminClient.createTopics(List(newTopic).asJava)
      
      // 等待创建完成
      createTopicsResult.all().get()
      // logger.info(s"✓ Kafka主题 $topic 创建成功")
      true
      
    } catch {
      case ex: ExecutionException if ex.getCause.isInstanceOf[org.apache.kafka.common.errors.TopicExistsException] =>
      // logger.info(s"主题 $topic 已存在")
        true
      case ex: Exception =>
      // logger.error(s"创建Kafka主题 $topic 失败: ${ex.getMessage}", ex)
        false
    }
  }
  
  /**
   * 发布消息到Kafka主题
   * 支持Spark批处理结果写入
   * 
   * @param topic 目标主题
   * @param message 消息内容
   * @param key 可选的消息key，用于分区
   * @return 发送成功返回true
   */
  def publishMessage(topic: String, message: String, key: Option[String] = None): Boolean = {
    try {
      val record = new ProducerRecord[String, String](topic, key.orNull, message)
      val future = producer.send(record)
      
      // 同步等待发送完成
      val metadata = future.get()
      // logger.debug(s"消息发送成功到主题 $topic, 分区: ${metadata.partition()}, 偏移量: ${metadata.offset()}")
      true
      
    } catch {
      case ex: Exception =>
      // logger.error(s"发送消息到主题 $topic 失败: ${ex.getMessage}", ex)
        false
    }
  }
  
  /**
   * 批量发布消息到Kafka主题
   * 
   * @param topic 目标主题
   * @param messages 消息列表
   * @return 成功发送的消息数量
   */
  def publishMessages(topic: String, messages: List[String]): Int = {
    var successCount = 0
    
    try {
      // logger.info(s"批量发送 ${messages.size} 条消息到主题 $topic")
      
      messages.zipWithIndex.foreach { case (message, index) =>
        val key = s"batch_${System.currentTimeMillis()}_$index"
        if (publishMessage(topic, message, Some(key))) {
          successCount += 1
        }
      }
      
      // 确保所有消息都发送完成
      producer.flush()
      // logger.info(s"✓ 成功发送 $successCount/${messages.size} 条消息到主题 $topic")
      
    } catch {
      case ex: Exception =>
      // logger.error(s"批量发送消息失败: ${ex.getMessage}", ex)
    }
    
    successCount
  }
  
  /**
   * 订阅Kafka主题并返回消息迭代器
   * 支持Flink流处理数据读取
   * 
   * @param topic 源主题
   * @param groupId 消费者组ID
   * @param maxRecords 每次拉取的最大记录数
   * @return 消息迭代器
   */
  def subscribeToTopic(topic: String, groupId: String = "hdp-framework", maxRecords: Int = 100): Iterator[String] = {
    val consumer = createConsumer(groupId)
    
    try {
      consumer.subscribe(List(topic).asJava)
      // logger.info(s"订阅主题 $topic，消费者组: $groupId")
      
      new Iterator[String] {
        private var buffer: List[String] = List.empty
        private var closed = false
        
        def hasNext: Boolean = {
          if (closed) return false
          
          if (buffer.isEmpty) {
            fillBuffer()
          }
          buffer.nonEmpty
        }
        
        def next(): String = {
          if (!hasNext) {
            throw new NoSuchElementException("No more messages")
          }
          
          val message = buffer.head
          buffer = buffer.tail
          message
        }
        
        private def fillBuffer(): Unit = {
          try {
            val records: ConsumerRecords[String, String] = consumer.poll(Duration.ofMillis(1000))
            buffer = records.asScala.map(_.value()).toList
            
            if (buffer.nonEmpty) {
      // logger.debug(s"从主题 $topic 拉取到 ${buffer.size} 条消息")
            }
          } catch {
            case ex: Exception =>
      // logger.error(s"从主题 $topic 拉取消息失败: ${ex.getMessage}", ex)
              closed = true
          }
        }
      }
      
    } catch {
      case ex: Exception =>
      // logger.error(s"订阅主题 $topic 失败: ${ex.getMessage}", ex)
        consumer.close()
        Iterator.empty
    }
  }
  
  /**
   * 获取主题的消息数量
   * 
   * @param topic 主题名称
   * @return 消息总数
   */
  def getTopicMessageCount(topic: String): Long = {
    val consumer = createConsumer(s"count-${System.currentTimeMillis()}")
    
    try {
      val partitions = consumer.partitionsFor(topic).asScala
      val topicPartitions = partitions.map(p => new org.apache.kafka.common.TopicPartition(topic, p.partition())).asJava
      
      consumer.assign(topicPartitions)
      consumer.seekToEnd(topicPartitions)
      
      val endOffsets = consumer.endOffsets(topicPartitions)
      consumer.seekToBeginning(topicPartitions)
      val beginOffsets = consumer.beginningOffsets(topicPartitions)
      
      val totalMessages = endOffsets.asScala.map { case (tp, endOffset) =>
        val beginOffset = beginOffsets.get(tp)
        endOffset - beginOffset
      }.sum
      
      // logger.info(s"主题 $topic 包含 $totalMessages 条消息")
      totalMessages
      
    } catch {
      case ex: Exception =>
      // logger.error(s"获取主题 $topic 消息数量失败: ${ex.getMessage}", ex)
        0L
    } finally {
      consumer.close()
    }
  }
  
  /**
   * 检查主题是否存在
   */
  def topicExists(topic: String): Boolean = {
    try {
      val topics = adminClient.listTopics().names().get()
      val exists = topics.contains(topic)
      // logger.debug(s"主题 $topic 存在性检查: $exists")
      exists
    } catch {
      case ex: Exception =>
      // logger.error(s"检查主题 $topic 是否存在失败: ${ex.getMessage}", ex)
        false
    }
  }
  
  /**
   * 删除主题
   */
  def deleteTopic(topic: String): Boolean = {
    try {
      // logger.info(s"正在删除主题: $topic")
      adminClient.deleteTopics(List(topic).asJava).all().get()
      // logger.info(s"✓ 主题 $topic 删除成功")
      true
    } catch {
      case ex: Exception =>
      // logger.error(s"删除主题 $topic 失败: ${ex.getMessage}", ex)
        false
    }
  }
  
  /**
   * 列出所有主题
   */
  def listTopics(): List[String] = {
    try {
      val topics = adminClient.listTopics().names().get().asScala.toList.sorted
      // logger.info(s"当前Kafka集群包含 ${topics.size} 个主题: ${topics.mkString(", ")}")
      topics
    } catch {
      case ex: Exception =>
      // logger.error(s"列出主题失败: ${ex.getMessage}", ex)
        List.empty
    }
  }
  
  /**
   * 关闭资源
   */
  def close(): Unit = {
    Try {
      producer.close()
      // logger.debug("Kafka生产者已关闭")
    }.recover { case ex => logger.warn(s"关闭生产者失败: ${ex.getMessage}") }
    
    Try {
      adminClient.close()
      // logger.debug("Kafka管理客户端已关闭")
    }.recover { case ex => logger.warn(s"关闭管理客户端失败: ${ex.getMessage}") }
    
      // logger.info("KafkaTopicsManager已关闭")
  }
  
  // ==================== 私有方法 ====================
  
  private def createAdminClient(): AdminClient = {
    val props = new Properties()
    props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokers)
    props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000")
    props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000")
    
    AdminClient.create(props)
  }
  
  private def createProducer(): KafkaProducer[String, String] = {
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers)
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.ACKS_CONFIG, "all")
    props.put(ProducerConfig.RETRIES_CONFIG, "3")
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
    
    new KafkaProducer[String, String](props)
  }
  
  private def createConsumer(groupId: String): KafkaConsumer[String, String] = {
    val props = new Properties()
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers)
    props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId)
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true")
    props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "1000")
    
    new KafkaConsumer[String, String](props)
  }
}

/**
 * KafkaTopicsManager工厂对象
 */
object KafkaTopicsManager extends LazyLogging {
  
  /**
   * 使用默认配置创建KafkaTopicsManager
   */
  def apply(): KafkaTopicsManager = {
    val brokers = sys.env.getOrElse("KAFKA_BROKERS", "localhost:9092")
      // logger.info(s"使用Kafka brokers: $brokers")
    new KafkaTopicsManager(brokers)
  }
  
  /**
   * 使用指定配置创建KafkaTopicsManager
   */
  def apply(brokers: String): KafkaTopicsManager = {
    new KafkaTopicsManager(brokers)
  }
  
  /**
   * 测试Kafka连接
   */
  def testConnection(brokers: String): Boolean = {
    val manager = new KafkaTopicsManager(brokers)
    try {
      manager.listTopics()
      // logger.info(s"✓ Kafka连接测试成功: $brokers")
      true
    } catch {
      case ex: Exception =>
      // logger.error(s"✗ Kafka连接测试失败: $brokers - ${ex.getMessage}")
        false
    } finally {
      manager.close()
    }
  }
}