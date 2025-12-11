package com.framework

/**
 * Processing Engine Layer - 处理引擎层
 * 
 * 职责：
 * - 封装Apache Spark和Apache Flink处理引擎
 * - 提供统一的数据处理接口
 * - 实现批处理和流处理逻辑
 * - 支持复杂的数据转换和计算
 * - 提供机器学习和图计算能力
 * - 处理引擎配置和性能调优
 */
package object processing {
  
  // 处理模式
  sealed trait ProcessingMode
  case object Batch extends ProcessingMode
  case object Stream extends ProcessingMode
  case object Hybrid extends ProcessingMode
  
  // 计算类型
  sealed trait ComputationType
  case object ETL extends ComputationType
  case object Analytics extends ComputationType
  case object ML extends ComputationType
  case object Graph extends ComputationType
  
  // 处理状态
  sealed trait ProcessingStatus
  case object Running extends ProcessingStatus
  case object Completed extends ProcessingStatus
  case object Failed extends ProcessingStatus
  case object Cancelled extends ProcessingStatus
}