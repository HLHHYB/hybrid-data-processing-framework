package com.framework

/**
 * Data Ingestion Layer - 数据摄取层
 * 
 * 职责：
 * - 负责从各种数据源（Kafka、HDFS、数据库、文件系统等）摄取数据
 * - 提供统一的数据输入接口
 * - 支持批处理和流处理数据源
 * - 数据格式转换和预处理
 * - 数据质量检查和验证
 * - 支持多种数据格式（JSON、Avro、Parquet等）
 */
package object ingestion {
  
  // 数据源类型枚举
  sealed trait DataSourceType
  case object KafkaSource extends DataSourceType
  case object HDFSSource extends DataSourceType
  case object DatabaseSource extends DataSourceType
  case object FileSystemSource extends DataSourceType
  
  // 数据格式类型
  sealed trait DataFormat
  case object JSON extends DataFormat
  case object AVRO extends DataFormat
  case object PARQUET extends DataFormat
  case object CSV extends DataFormat
}