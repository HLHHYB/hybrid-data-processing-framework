package com.framework

/**
 * Task Delegation Layer - 任务委派层
 * 
 * 职责：
 * - 负责任务调度和分配决策
 * - 根据任务特性选择合适的处理引擎（Spark或Flink）
 * - 任务优先级管理和资源分配
 * - 负载均衡和性能优化
 * - 任务状态监控和故障恢复
 * - 提供任务执行策略配置
 */
package object delegation {
  
  // 处理引擎类型
  sealed trait ProcessingEngine
  case object SparkEngine extends ProcessingEngine
  case object FlinkEngine extends ProcessingEngine
  
  // 任务类型
  sealed trait TaskType
  case object BatchProcessing extends TaskType
  case object StreamProcessing extends TaskType
  case object MachineLearning extends TaskType
  case object GraphProcessing extends TaskType
  
  // 任务优先级
  sealed trait Priority
  case object High extends Priority
  case object Medium extends Priority
  case object Low extends Priority
}