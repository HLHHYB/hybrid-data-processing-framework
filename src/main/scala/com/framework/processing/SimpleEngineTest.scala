package com.framework.processing

import com.typesafe.scalalogging.LazyLogging

/**
 * 简化的统一处理引擎测试程序
 * 避免复杂依赖，只测试基础接口功能
 */
object SimpleEngineTest extends App with LazyLogging {
  
      // logger.info("=== 简化统一处理引擎接口测试 ===")
  
  testEngineFactory()
  
  def testEngineFactory(): Unit = {
      // logger.info("--- 测试引擎工厂基础功能 ---")
    
    try {
      // 测试支持的引擎类型
      val supportedEngines = EngineFactory.getSupportedEngines
      // logger.info(s"支持的引擎类型: ${supportedEngines.mkString(", ")}")
      
      // 测试引擎类型检查
      // logger.info(s"Spark支持: ${EngineFactory.isEngineSupported("spark")}")
      // logger.info(s"Flink支持: ${EngineFactory.isEngineSupported("flink")}")
      // logger.info(s"Unknown支持: ${EngineFactory.isEngineSupported("unknown")}")
      
      // 测试默认配置获取
      val sparkConfig = EngineFactory.getDefaultConfig("spark")
      // logger.info(s"Spark默认配置获取: ${if (sparkConfig.nonEmpty) "成功" else "为空"}")
      
      val flinkConfig = EngineFactory.getDefaultConfig("flink")
      // logger.info(s"Flink默认配置获取: ${if (flinkConfig.nonEmpty) "成功" else "为空"}")
      
      // 测试无效引擎类型异常处理
      try {
        EngineFactory.create("invalid")
      // logger.error("应该抛出异常但没有")
      } catch {
        case e: IllegalArgumentException =>
      // logger.info(s"✓ 正确捕获无效引擎类型异常: ${e.getMessage}")
        case e: Exception =>
      // logger.warn(s"捕获到其他异常: ${e.getClass.getSimpleName} - ${e.getMessage}")
      }
      
      // logger.info("✓ 引擎工厂基础功能测试完成")
      
    } catch {
      case e: Exception =>
      // logger.error(s"引擎工厂测试失败: ${e.getMessage}", e)
    }
  }
  
      // logger.info("=== 简化测试完成 ===")
}