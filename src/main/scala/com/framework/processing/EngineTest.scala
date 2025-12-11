package com.framework.processing

import com.typesafe.scalalogging.LazyLogging
import scala.util.{Try, Success, Failure}

/**
 * 统一处理引擎测试程序
 * 测试ProcessingEngine接口和EngineFactory工厂
 */
object EngineTest extends App with LazyLogging {
  
      // logger.info("=== 统一处理引擎接口测试 ===")
  
  testEngineFactory()
  testSparkEngine()
  testFlinkEngine()
  testEngineComparison()
  
  def testEngineFactory(): Unit = {
      // logger.info("--- 测试引擎工厂 ---")
    
    try {
      // 测试支持的引擎类型
      // logger.info(s"支持的引擎类型: ${EngineFactory.getSupportedEngines.mkString(", ")}")
      
      // 测试引擎类型检查
      // logger.info(s"Spark支持: ${EngineFactory.isEngineSupported("spark")}")
      // logger.info(s"Flink支持: ${EngineFactory.isEngineSupported("flink")}")
      // logger.info(s"Unknown支持: ${EngineFactory.isEngineSupported("unknown")}")
      
      // 测试默认配置
      val sparkConfig = EngineFactory.getDefaultConfig("spark")
      // logger.info(s"Spark默认配置: ${sparkConfig.size}个参数")
      
      val flinkConfig = EngineFactory.getDefaultConfig("flink")
      // logger.info(s"Flink默认配置: ${flinkConfig.size}个参数")
      
      // 测试无效引擎类型
      Try {
        EngineFactory.create("invalid")
      } match {
        case Success(_) => logger.error("应该抛出异常")
        case Failure(e) => logger.info(s"正确捕获异常: ${e.getMessage}")
      }
      
      // logger.info("引擎工厂测试完成")
      
    } catch {
      case e: Exception =>
      // logger.error(s"引擎工厂测试失败: ${e.getMessage}", e)
    }
  }
  
  def testSparkEngine(): Unit = {
      // logger.info("--- 测试Spark引擎接口 ---")
    
    var sparkEngine: ProcessingEngine = null
    
    try {
      // 创建Spark引擎
      sparkEngine = EngineFactory.create("spark")
      // logger.info(s"创建Spark引擎成功: ${sparkEngine.getEngineType}")
      
      // 获取引擎信息
      val engineInfo = sparkEngine.getEngineInfo
      // logger.info(s"引擎信息: ${engineInfo.engineType} v${engineInfo.version}")
      // logger.info(s"引擎能力: ${engineInfo.capabilities.mkString(", ")}")
      // logger.info(s"引擎状态: ${engineInfo.status}")
      
      // 测试配置验证
      val testConfig = Map(
        "input.path" -> "./test-data.json",
        "data.format" -> "json",
        "output.path" -> "./output"
      )
      
      val validation = sparkEngine.validateConfig(testConfig)
      // logger.info(s"配置验证: ${validation.valid} - ${validation.message}")
      
      // 测试作业提交（模拟）
      // logger.info(">>> 测试Spark作业提交")
      // 注意：这里需要实际的数据文件才能成功
      // val jobId = sparkEngine.submit("./test-data.json", testConfig)
      // logger.info(s"作业提交成功: $jobId")
      
      // logger.info("Spark引擎接口测试完成")
      
    } catch {
      case e: Exception =>
      // logger.error(s"Spark引擎测试失败: ${e.getMessage}", e)
    } finally {
      if (sparkEngine != null) {
        try {
          sparkEngine.stop()
      // logger.info("Spark引擎已停止")
        } catch {
          case e: Exception => logger.warn(s"停止Spark引擎时出错: ${e.getMessage}")
        }
      }
    }
  }
  
  def testFlinkEngine(): Unit = {
      // logger.info("--- 测试Flink引擎接口 ---")
    
    var flinkEngine: ProcessingEngine = null
    
    try {
      // 创建Flink引擎
      flinkEngine = EngineFactory.create("flink")
      // logger.info(s"创建Flink引擎成功: ${flinkEngine.getEngineType}")
      
      // 获取引擎信息
      val engineInfo = flinkEngine.getEngineInfo
      // logger.info(s"引擎信息: ${engineInfo.engineType} v${engineInfo.version}")
      // logger.info(s"引擎能力: ${engineInfo.capabilities.mkString(", ")}")
      // logger.info(s"引擎状态: ${engineInfo.status}")
      
      // 测试配置验证
      val testConfig = Map(
        "kafka.brokers" -> "localhost:9092",
        "kafka.topic" -> "test-topic",
        "source.type" -> "simulation"
      )
      
      val validation = flinkEngine.validateConfig(testConfig)
      // logger.info(s"配置验证: ${validation.valid} - ${validation.message}")
      
      // 测试模拟流作业提交
      // logger.info(">>> 测试Flink流作业提交")
      val jobId = flinkEngine.submit("test-topic", testConfig)
      // logger.info(s"流作业提交成功: $jobId")
      
      // 等待一段时间并检查状态
      Thread.sleep(2000)
      val status = flinkEngine.getStatus(jobId)
      // logger.info(s"作业状态: $status")
      
      // 取消作业
      val cancelled = flinkEngine.cancelJob(jobId)
      // logger.info(s"作业取消: $cancelled")
      
      // logger.info("Flink引擎接口测试完成")
      
    } catch {
      case e: Exception =>
      // logger.error(s"Flink引擎测试失败: ${e.getMessage}", e)
    } finally {
      if (flinkEngine != null) {
        try {
          flinkEngine.stop()
      // logger.info("Flink引擎已停止")
        } catch {
          case e: Exception => logger.warn(s"停止Flink引擎时出错: ${e.getMessage}")
        }
      }
    }
  }
  
  def testEngineComparison(): Unit = {
      // logger.info("--- 引擎能力对比测试 ---")
    
    try {
      val sparkEngine = EngineFactory.create("spark")
      val flinkEngine = EngineFactory.create("flink")
      
      val sparkInfo = sparkEngine.getEngineInfo
      val flinkInfo = flinkEngine.getEngineInfo
      
      // logger.info("=== 引擎对比 ===")
      // logger.info(s"Spark: ${sparkInfo.engineType} v${sparkInfo.version}")
      // logger.info(s"  能力: ${sparkInfo.capabilities.mkString(", ")}")
      // logger.info(s"  状态: ${sparkInfo.status}")
      
      // logger.info(s"Flink: ${flinkInfo.engineType} v${flinkInfo.version}")
      // logger.info(s"  能力: ${flinkInfo.capabilities.mkString(", ")}")
      // logger.info(s"  状态: ${flinkInfo.status}")
      
      // 配置要求示例
      // logger.info("Spark典型配置: input.path, data.format")
      // logger.info("Flink典型配置: kafka.brokers, kafka.topic")
      
      // 清理
      sparkEngine.stop()
      flinkEngine.stop()
      
      // logger.info("引擎对比测试完成")
      
    } catch {
      case e: Exception =>
      // logger.error(s"引擎对比测试失败: ${e.getMessage}", e)
    }
  }
}