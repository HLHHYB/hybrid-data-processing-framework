package com.framework

/**
 * 数据交换层 (Data Exchange Layer)
 * 
 * 负责在Spark和Flink之间进行数据交换和格式转换：
 * 
 * 主要功能：
 * - Kafka主题管理：创建、发布、订阅消息，支持跨引擎数据传递
 * - HDFS检查点：保存和读取中间处理结果，支持容错恢复
 * - 格式转换：JSON、CSV、Avro格式之间的智能转换
 * - 数据路由：根据处理需求路由数据到合适的引擎
 * - 集成协调：统一的数据交换服务和监控
 * 
 * 核心组件：
 * - KafkaTopicsManager：Kafka主题和消息管理，支持批量操作和状态监控
 * - HDFSCheckpointManager：HDFS检查点管理，支持元数据和版本控制
 * - FormatConverter：数据格式转换器，支持模式映射和数据验证
 * - DataExchangeIntegration：集成服务层，提供统一的数据交换API
 * 
 * 数据交换模式：
 * 1. Spark → Kafka → Flink：批处理结果传递给实时处理
 * 2. Flink → HDFS → Spark：实时数据持久化供批处理分析
 * 3. 双向通信：支持Spark和Flink之间的双向数据交换
 * 4. 中间结果缓存：关键处理节点的检查点保存
 * 
 * 使用场景：
 * - 混合批流处理工作流
 * - 实时数据增强和聚合
 * - 数据质量监控和修复
 * - 多引擎协作的复杂分析任务
 */
package object exchange {
  
  // 数据交换存储类型
  sealed trait StorageType
  case object Memory extends StorageType
  case object Disk extends StorageType
  case object HDFS extends StorageType
  case object Kafka extends StorageType
  case object S3 extends StorageType
  
  // 数据序列化格式
  sealed trait SerializationFormat
  case object JavaSerialization extends SerializationFormat
  case object KryoSerialization extends SerializationFormat
  case object AvroSerialization extends SerializationFormat
  case object ProtobufSerialization extends SerializationFormat
  case object JsonSerialization extends SerializationFormat
  
  // 数据格式类型
  sealed trait DataFormat
  case object JSONFormat extends DataFormat
  case object CSVFormat extends DataFormat
  case object AvroFormat extends DataFormat
  case object ParquetFormat extends DataFormat
  
  // 缓存策略
  sealed trait CacheStrategy
  case object LRU extends CacheStrategy
  case object LFU extends CacheStrategy
  case object FIFO extends CacheStrategy
  case object TTL extends CacheStrategy
  
  // 数据交换方向
  sealed trait ExchangeDirection
  case object SparkToFlink extends ExchangeDirection
  case object FlinkToSpark extends ExchangeDirection
  case object Bidirectional extends ExchangeDirection
  
  // 处理引擎类型
  sealed trait EngineType
  case object Spark extends EngineType
  case object Flink extends EngineType
  case object Mixed extends EngineType
}