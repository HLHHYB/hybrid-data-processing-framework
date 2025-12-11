package com.framework.processing

import com.typesafe.config.{Config, ConfigFactory}
import com.typesafe.scalalogging.LazyLogging
import scala.util.{Try, Success, Failure}

/**
 * 处理引擎工厂
 * 根据引擎类型创建相应的处理引擎实例
 * 
 * 支持的引擎类型：
 * - spark: Apache Spark批处理引擎
 * - flink: Apache Flink流处理引擎
 */
object EngineFactory extends LazyLogging {
  
  private val config: Config = ConfigFactory.load()
  
  /**
   * 创建处理引擎实例
   * @param engineType 引擎类型 ("spark" 或 "flink")
   * @return 处理引擎实例
   * @throws IllegalArgumentException 当引擎类型不支持时
   */
  def create(engineType: String): ProcessingEngine = {
      // logger.info(s"创建处理引擎: $engineType")
    
    engineType.toLowerCase.trim match {
      case "spark" => 
      // logger.debug("创建Spark处理引擎")
        createSparkEngine()
        
      case "flink" => 
      // logger.debug("创建Flink处理引擎")
        createFlinkEngine()
        
      case unknown => 
        val errorMsg = s"不支持的引擎类型: $unknown. 支持的类型: spark, flink"
      // logger.error(errorMsg)
        throw new IllegalArgumentException(errorMsg)
    }
  }
  
  /**
   * 根据配置创建处理引擎
   * @param engineType 引擎类型
   * @param customConfig 自定义配置
   * @return 处理引擎实例
   */
  def createWithConfig(engineType: String, customConfig: Map[String, String]): ProcessingEngine = {
      // logger.info(s"创建处理引擎 $engineType，使用自定义配置: ${customConfig.keys.mkString(", ")}")
    
    engineType.toLowerCase.trim match {
      case "spark" => 
        createSparkEngine(Some(customConfig))
        
      case "flink" => 
        createFlinkEngine(Some(customConfig))
        
      case unknown => 
        val errorMsg = s"不支持的引擎类型: $unknown"
      // logger.error(errorMsg)
        throw new IllegalArgumentException(errorMsg)
    }
  }
  
  /**
   * 创建Spark处理引擎
   */
  private def createSparkEngine(customConfig: Option[Map[String, String]] = None): ProcessingEngine = {
    Try {
      // 创建Spark处理器包装器
      val sparkProcessor = new SparkProcessor()
      new SparkProcessorWrapper(sparkProcessor, customConfig)
    } match {
      case Success(engine) => 
      // logger.info("Spark处理引擎创建成功")
        engine
      case Failure(exception) => 
      // logger.error(s"创建Spark处理引擎失败: ${exception.getMessage}", exception)
        throw new RuntimeException(s"创建Spark处理引擎失败", exception)
    }
  }
  
  /**
   * 创建Flink处理引擎
   */
  private def createFlinkEngine(customConfig: Option[Map[String, String]] = None): ProcessingEngine = {
    Try {
      // 创建Flink模拟器
      val flinkSimulator = FlinkSimulator.local(parallelism = 2)
      new FlinkSimulatorWrapper(flinkSimulator, customConfig)
    } match {
      case Success(engine) => 
      // logger.info("Flink处理引擎创建成功")
        engine
      case Failure(exception) => 
      // logger.error(s"创建Flink处理引擎失败: ${exception.getMessage}", exception)
        throw new RuntimeException(s"创建Flink处理引擎失败", exception)
    }
  }
  
  /**
   * 获取所有支持的引擎类型
   * @return 支持的引擎类型列表
   */
  def getSupportedEngines: List[String] = {
    List("spark", "flink")
  }
  
  /**
   * 检查引擎类型是否支持
   * @param engineType 引擎类型
   * @return 是否支持
   */
  def isEngineSupported(engineType: String): Boolean = {
    getSupportedEngines.contains(engineType.toLowerCase.trim)
  }
  
  /**
   * 获取引擎默认配置
   * @param engineType 引擎类型
   * @return 默认配置
   */
  def getDefaultConfig(engineType: String): Map[String, String] = {
    engineType.toLowerCase.trim match {
      case "spark" => getSparkDefaultConfig
      case "flink" => getFlinkDefaultConfig
      case _ => Map.empty
    }
  }
  
  /**
   * 获取Spark默认配置
   */
  private def getSparkDefaultConfig: Map[String, String] = {
    Map(
      "spark.master" -> config.getString("spark.master"),
      "spark.app.name" -> config.getString("spark.app-name"),
      "spark.executor.memory" -> config.getString("spark.executor.memory"),
      "spark.executor.cores" -> config.getInt("spark.executor.cores").toString,
      "spark.serializer" -> config.getString("spark.serializer")
    )
  }
  
  /**
   * 获取Flink默认配置
   */
  private def getFlinkDefaultConfig: Map[String, String] = {
    Map(
      "flink.parallelism" -> config.getInt("flink.parallelism").toString,
      "flink.jobmanager.rpc.address" -> config.getString("flink.jobmanager.rpc.address"),
      "flink.jobmanager.rpc.port" -> config.getInt("flink.jobmanager.rpc.port").toString,
      "flink.checkpointing.enabled" -> config.getBoolean("flink.checkpointing.enabled").toString,
      "flink.checkpointing.interval" -> config.getInt("flink.checkpointing.interval").toString
    )
  }
  
  /**
   * 创建引擎并验证配置
   * @param engineType 引擎类型
   * @param config 配置参数
   * @return 验证成功的引擎实例
   */
  def createAndValidate(engineType: String, config: Map[String, String]): ProcessingEngine = {
      // logger.info(s"创建并验证处理引擎: $engineType")
    
    val engine = create(engineType)
    
    // 验证配置
    val validationResult = engine.validateConfig(config)
    if (!validationResult.valid) {
      val errorMsg = s"引擎配置验证失败: ${validationResult.message}"
      // logger.error(errorMsg)
      throw new IllegalArgumentException(errorMsg)
    }
    
      // logger.info(s"处理引擎 $engineType 创建并验证成功")
    engine
  }
  
  /**
   * 批量创建多个引擎实例
   * @param engineConfigs 引擎配置列表 (engineType, config)
   * @return 创建成功的引擎实例列表
   */
  def createMultiple(engineConfigs: List[(String, Map[String, String])]): List[ProcessingEngine] = {
      // logger.info(s"批量创建处理引擎，数量: ${engineConfigs.size}")
    
    val engines = engineConfigs.map { case (engineType, config) =>
      Try {
        createWithConfig(engineType, config)
      } match {
        case Success(engine) => 
      // logger.debug(s"成功创建引擎: $engineType")
          Some(engine)
        case Failure(exception) => 
      // logger.warn(s"创建引擎失败: $engineType, 错误: ${exception.getMessage}")
          None
      }
    }.flatten
    
      // logger.info(s"批量创建完成，成功: ${engines.size}/${engineConfigs.size}")
    engines
  }
}

/**
 * 引擎工厂配置
 */
case class EngineFactoryConfig(
  defaultSparkConfig: Map[String, String] = Map.empty,
  defaultFlinkConfig: Map[String, String] = Map.empty,
  enableValidation: Boolean = true,
  maxRetries: Int = 3
)

/**
 * 引擎创建结果
 */
case class EngineCreationResult(
  success: Boolean,
  engineType: String,
  engine: Option[ProcessingEngine] = None,
  errorMessage: Option[String] = None,
  creationTimeMs: Long = 0L
)