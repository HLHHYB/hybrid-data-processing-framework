package com.framework.processing

import scala.concurrent.Future
import scala.util.{Try, Success, Failure}

/**
 * 统一的处理引擎接口
 * 定义所有处理引擎必须实现的核心方法
 * 
 * 根据论文设计，统一Spark和Flink的接口
 */
trait ProcessingEngine {
  
  /**
   * 提交作业到处理引擎
   * @param inputPath 输入数据路径或Kafka主题
   * @param config 作业配置参数
   * @return 作业ID
   */
  def submit(inputPath: String, config: Map[String, String]): String
  
  /**
   * 获取作业状态
   * @param jobId 作业ID
   * @return 作业状态描述
   */
  def getStatus(jobId: String): String
  
  /**
   * 停止处理引擎
   */
  def stop(): Unit
  
  /**
   * 获取引擎类型
   * @return 引擎类型名称
   */
  def getEngineType: String
  
  /**
   * 异步提交作业
   * @param inputPath 输入数据路径
   * @param config 配置参数
   * @return Future包装的作业ID
   */
  def submitAsync(inputPath: String, config: Map[String, String]): Future[String] = {
    import scala.concurrent.ExecutionContext.Implicits.global
    Future {
      submit(inputPath, config)
    }
  }
  
  /**
   * 取消作业
   * @param jobId 作业ID
   * @return 是否成功取消
   */
  def cancelJob(jobId: String): Boolean = {
    Try {
      // 默认实现：尝试通过状态检查判断是否可以取消
      val status = getStatus(jobId)
      status match {
        case s if s.contains("RUNNING") || s.contains("SUBMITTED") => true
        case _ => false
      }
    }.getOrElse(false)
  }
  
  /**
   * 验证配置参数
   * @param config 配置参数
   * @return 验证结果
   */
  def validateConfig(config: Map[String, String]): ValidationResult = {
    // 默认验证实现
    val required = getRequiredConfigKeys
    val missing = required.filterNot(config.contains)
    
    if (missing.nonEmpty) {
      ValidationResult(
        valid = false, 
        message = s"缺少必需的配置参数: ${missing.mkString(", ")}"
      )
    } else {
      ValidationResult(valid = true, message = "配置参数验证通过")
    }
  }
  
  /**
   * 获取必需的配置参数键
   * 子类应重写此方法
   */
  protected def getRequiredConfigKeys: Set[String] = Set.empty
  
  /**
   * 获取引擎信息
   * @return 引擎详细信息
   */
  def getEngineInfo: EngineInfo = {
    EngineInfo(
      engineType = getEngineType,
      version = getEngineVersion,
      capabilities = getEngineCapabilities,
      status = getEngineStatus
    )
  }
  
  /**
   * 获取引擎版本
   */
  protected def getEngineVersion: String = "unknown"
  
  /**
   * 获取引擎能力
   */
  protected def getEngineCapabilities: List[String] = List.empty
  
  /**
   * 获取引擎状态
   */
  protected def getEngineStatus: String = "unknown"
}

/**
 * 配置验证结果
 */
case class ValidationResult(
  valid: Boolean,
  message: String
)

/**
 * 引擎信息
 */
case class EngineInfo(
  engineType: String,
  version: String,
  capabilities: List[String],
  status: String
)

/**
 * 作业执行结果
 */
case class JobExecutionResult(
  success: Boolean,
  jobId: String,
  executionTimeMs: Long,
  errorMessage: Option[String] = None,
  outputPath: Option[String] = None
)

/**
 * 作业配置
 */
case class JobConfig(
  jobName: String,
  inputPath: String,
  outputPath: String,
  format: String = "json",
  parallelism: Int = 2,
  extraConfig: Map[String, String] = Map.empty
) {
  
  /**
   * 转换为Map格式
   */
  def toMap: Map[String, String] = {
    Map(
      "job.name" -> jobName,
      "input.path" -> inputPath,
      "output.path" -> outputPath,
      "data.format" -> format,
      "parallelism" -> parallelism.toString
    ) ++ extraConfig
  }
}

/**
 * 作业状态枚举
 */
object JobStatus extends Enumeration {
  type JobStatus = Value
  val SUBMITTED, RUNNING, FINISHED, FAILED, CANCELLED, UNKNOWN = Value
  
  /**
   * 从字符串解析状态
   */
  def fromString(status: String): JobStatus = {
    status.toUpperCase match {
      case "SUBMITTED" | "CREATED" | "INITIALIZING" => SUBMITTED
      case "RUNNING" | "DEPLOYING" | "RESTARTING" => RUNNING
      case "FINISHED" | "SUCCEEDED" | "COMPLETED" => FINISHED
      case "FAILED" | "FAILING" => FAILED
      case "CANCELLED" | "CANCELED" | "CANCELLING" => CANCELLED
      case _ => UNKNOWN
    }
  }
  
  /**
   * 判断是否为最终状态
   */
  def isFinalState(status: JobStatus): Boolean = {
    status match {
      case FINISHED | FAILED | CANCELLED => true
      case _ => false
    }
  }
  
  /**
   * 判断是否为运行状态
   */
  def isRunningState(status: JobStatus): Boolean = {
    status match {
      case SUBMITTED | RUNNING => true
      case _ => false
    }
  }
}