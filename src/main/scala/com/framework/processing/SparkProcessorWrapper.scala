package com.framework.processing

import com.typesafe.scalalogging.LazyLogging
import org.apache.spark.sql.SparkSession
import scala.util.{Try, Success, Failure}
import java.util.UUID
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import scala.collection.mutable

/**
 * Spark处理器包装器
 * 实现统一的ProcessingEngine接口
 * 将SparkProcessor适配为标准的处理引擎接口
 */
class SparkProcessorWrapper(
  private val sparkProcessor: SparkProcessor,
  private val customConfig: Option[Map[String, String]] = None
) extends ProcessingEngine with LazyLogging {
  
  // 作业状态跟踪
  private val jobStatusMap = mutable.Map[String, String]()
  private val jobStartTimeMap = mutable.Map[String, Long]()
  
  /**
   * 提交Spark批处理作业
   */
  override def submit(inputPath: String, config: Map[String, String]): String = {
      // logger.info(s"提交Spark作业: 输入路径=$inputPath")
      // logger.debug(s"作业配置: ${config.keys.mkString(", ")}")
    
    val jobId = generateJobId()
    val startTime = System.currentTimeMillis()
    
    try {
      // 记录作业开始
      jobStatusMap(jobId) = "SUBMITTED"
      jobStartTimeMap(jobId) = startTime
      
      // 获取配置参数
      val format = config.getOrElse("data.format", "json")
      val outputPath = config.getOrElse("output.path", "./output")
      val jobName = config.getOrElse("job.name", s"spark-job-$jobId")
      
      // logger.debug(s"作业参数: format=$format, output=$outputPath, name=$jobName")
      
      // 更新状态为运行中
      jobStatusMap(jobId) = "RUNNING"
      
      // 执行Spark批处理
      sparkProcessor.processBatch(inputPath, format)
      
      // 更新状态为完成
      jobStatusMap(jobId) = "FINISHED"
      
      val executionTime = System.currentTimeMillis() - startTime
      // logger.info(s"Spark作业完成: jobId=$jobId, 执行时间=${executionTime}ms")
      
      jobId
      
    } catch {
      case e: Exception =>
        jobStatusMap(jobId) = "FAILED"
      // logger.error(s"Spark作业执行失败: jobId=$jobId, 错误: ${e.getMessage}", e)
        throw new RuntimeException(s"Spark作业执行失败: ${e.getMessage}", e)
    }
  }
  
  /**
   * 获取作业状态
   */
  override def getStatus(jobId: String): String = {
    jobStatusMap.getOrElse(jobId, "UNKNOWN") match {
      case "SUBMITTED" => "作业已提交，等待执行"
      case "RUNNING" => {
        val startTime = jobStartTimeMap.getOrElse(jobId, System.currentTimeMillis())
        val runningTime = System.currentTimeMillis() - startTime
        s"作业运行中，已运行 ${runningTime}ms"
      }
      case "FINISHED" => {
        val startTime = jobStartTimeMap.getOrElse(jobId, 0L)
        val totalTime = if (startTime > 0) s"，总执行时间 ${System.currentTimeMillis() - startTime}ms" else ""
        s"作业执行成功$totalTime"
      }
      case "FAILED" => "作业执行失败"
      case "CANCELLED" => "作业已取消"
      case _ => s"未知作业状态: jobId=$jobId"
    }
  }
  
  /**
   * 停止Spark处理器
   */
  override def stop(): Unit = {
      // logger.info("停止Spark处理器")
    
    try {
      // 取消所有运行中的作业
      val runningJobs = jobStatusMap.filter(_._2 == "RUNNING").keys
      runningJobs.foreach { jobId =>
        jobStatusMap(jobId) = "CANCELLED"
      // logger.debug(s"取消作业: $jobId")
      }
      
      // 停止Spark处理器
      sparkProcessor.stop()
      
      // logger.info("Spark处理器已停止")
      
    } catch {
      case e: Exception =>
      // logger.error(s"停止Spark处理器时发生错误: ${e.getMessage}", e)
        throw e
    }
  }
  
  /**
   * 获取引擎类型
   */
  override def getEngineType: String = "spark"
  
  /**
   * 取消作业
   */
  override def cancelJob(jobId: String): Boolean = {
      // logger.info(s"尝试取消Spark作业: $jobId")
    
    jobStatusMap.get(jobId) match {
      case Some("RUNNING") | Some("SUBMITTED") =>
        jobStatusMap(jobId) = "CANCELLED"
      // logger.info(s"作业已取消: $jobId")
        true
      case Some(status) =>
      // logger.warn(s"无法取消作业 $jobId，当前状态: $status")
        false
      case None =>
      // logger.warn(s"作业不存在: $jobId")
        false
    }
  }
  
  /**
   * 获取必需的配置参数键
   */
  override protected def getRequiredConfigKeys: Set[String] = {
    Set(
      "input.path",
      "data.format"
    )
  }
  
  /**
   * 获取引擎版本
   */
  override protected def getEngineVersion: String = {
    try {
      val spark = SparkSession.getActiveSession.orElse(sparkProcessor.getSparkSession)
      spark.map(_.version).getOrElse("unknown")
    } catch {
      case _: Exception => "unknown"
    }
  }
  
  /**
   * 获取引擎能力
   */
  override protected def getEngineCapabilities: List[String] = {
    List(
      "批处理",
      "SQL查询", 
      "数据统计",
      "文件读取",
      "JSON处理",
      "CSV处理",
      "数据聚合",
      "数据转换"
    )
  }
  
  /**
   * 获取引擎状态
   */
  override protected def getEngineStatus: String = {
    try {
      val spark = SparkSession.getActiveSession.orElse(sparkProcessor.getSparkSession)
      if (spark.isDefined) {
        val runningJobs = jobStatusMap.count(_._2 == "RUNNING")
        s"运行中 (活跃作业: $runningJobs)"
      } else {
        "已停止"
      }
    } catch {
      case _: Exception => "未知"
    }
  }
  
  /**
   * 生成唯一的作业ID
   */
  private def generateJobId(): String = {
    val timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))
    val uuid = UUID.randomUUID().toString.take(8)
    s"spark-$timestamp-$uuid"
  }
  
  /**
   * 获取作业执行统计
   */
  def getJobStatistics: Map[String, Int] = {
    val stats = jobStatusMap.values.groupBy(identity).mapValues(_.size)
    Map(
      "总作业数" -> jobStatusMap.size,
      "运行中" -> stats.getOrElse("RUNNING", 0),
      "已完成" -> stats.getOrElse("FINISHED", 0),
      "失败" -> stats.getOrElse("FAILED", 0),
      "已取消" -> stats.getOrElse("CANCELLED", 0)
    )
  }
  
  /**
   * 获取所有作业信息
   */
  def getAllJobs: Map[String, Map[String, Any]] = {
    jobStatusMap.map { case (jobId, status) =>
      jobId -> Map(
        "status" -> status,
        "startTime" -> jobStartTimeMap.get(jobId),
        "statusDescription" -> getStatus(jobId)
      )
    }.toMap
  }
  
  /**
   * 清理已完成的作业记录
   */
  def cleanupCompletedJobs(): Int = {
    val completedStates = Set("FINISHED", "FAILED", "CANCELLED")
    val toRemove = jobStatusMap.filter { case (_, status) => completedStates.contains(status) }.keys.toList
    
    toRemove.foreach { jobId =>
      jobStatusMap.remove(jobId)
      jobStartTimeMap.remove(jobId)
    }
    
      // logger.info(s"清理了 ${toRemove.size} 个已完成的作业记录")
    toRemove.size
  }
}