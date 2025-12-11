package com.framework.processing

import org.apache.spark.launcher.{SparkLauncher, SparkAppHandle}
import com.typesafe.scalalogging.LazyLogging
import com.typesafe.config.{Config, ConfigFactory}
import scala.util.{Try, Success, Failure}
import scala.concurrent.{Future, ExecutionContext, Promise}
import java.io.File
import java.util.concurrent.Executors
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

/**
 * Spark作业提交器
 * 使用SparkLauncher API提交和监控Spark作业
 * 
 * @param config 配置对象
 */
class SparkJobSubmitter(config: Config = ConfigFactory.load()) extends LazyLogging {
  
  implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(Executors.newCachedThreadPool())
  
  private val sparkHome = getSparkHome
  private val activeJobs = scala.collection.mutable.Map[String, SparkAppHandle]()
  
  /**
   * 提交批处理作业
   * 
   * @param jobConfig 作业配置
   * @return 作业句柄的Future
   */
  def submitBatchJob(jobConfig: SparkJobConfig): Future[SparkJobResult] = {
      // logger.info(s"提交Spark批处理作业: ${jobConfig.jobName}")
    
    val promise = Promise[SparkJobResult]()
    val jobStartTime = System.currentTimeMillis()
    
    Try {
      val launcher = createSparkLauncher(jobConfig)
      val appHandle = launcher.startApplication()
      
      // 保存作业引用
      activeJobs(jobConfig.jobId) = appHandle
      
      // 监控作业状态
      monitorJob(appHandle, jobConfig, jobStartTime, promise)
      
    } match {
      case Success(_) =>
      // logger.info(s"作业 ${jobConfig.jobName} 提交成功")
      case Failure(exception) =>
      // logger.error(s"作业 ${jobConfig.jobName} 提交失败: ${exception.getMessage}", exception)
        promise.failure(exception)
    }
    
    promise.future
  }
  
  /**
   * 创建SparkLauncher
   */
  private def createSparkLauncher(jobConfig: SparkJobConfig): SparkLauncher = {
    val launcher = new SparkLauncher()
      .setSparkHome(sparkHome)
      .setMaster(jobConfig.master)
      .setAppName(jobConfig.jobName)
      .setMainClass(jobConfig.mainClass)
      .setAppResource(jobConfig.jarPath)
      .addAppArgs(jobConfig.args: _*)
    
    // 设置Spark配置
    jobConfig.sparkConf.foreach { case (key, value) =>
      launcher.setConf(key, value)
    }
    
    // 设置环境变量
    jobConfig.env.foreach { case (key, value) =>
      launcher.setConf(s"spark.executorEnv.$key", value)
    }
    
    // 设置输出重定向
    if (jobConfig.redirectOutput) {
      launcher.redirectOutput(new File(s"${jobConfig.outputDir}/spark-${jobConfig.jobId}.log"))
      launcher.redirectError(new File(s"${jobConfig.outputDir}/spark-${jobConfig.jobId}.err"))
    }
    
      // logger.debug(s"SparkLauncher配置: master=${jobConfig.master}, class=${jobConfig.mainClass}")
    launcher
  }
  
  /**
   * 监控作业执行
   */
  private def monitorJob(
    appHandle: SparkAppHandle, 
    jobConfig: SparkJobConfig,
    startTime: Long,
    promise: Promise[SparkJobResult]
  ): Unit = {
    
    val listener = new SparkAppHandle.Listener {
      override def stateChanged(handle: SparkAppHandle): Unit = {
        val state = handle.getState
      // logger.info(s"作业 ${jobConfig.jobName} 状态变更: $state")
        
        state match {
          case SparkAppHandle.State.FINISHED =>
            val executionTime = System.currentTimeMillis() - startTime
            val result = SparkJobResult(
              jobId = jobConfig.jobId,
              jobName = jobConfig.jobName,
              success = true,
              executionTimeMs = executionTime,
              applicationId = Option(handle.getAppId),
              finalState = state.toString,
              errorMessage = None
            )
            
            activeJobs.remove(jobConfig.jobId)
            promise.success(result)
            
          case SparkAppHandle.State.FAILED | SparkAppHandle.State.KILLED =>
            val executionTime = System.currentTimeMillis() - startTime
            val errorMsg = s"作业执行失败，状态: $state"
            
            val result = SparkJobResult(
              jobId = jobConfig.jobId,
              jobName = jobConfig.jobName,
              success = false,
              executionTimeMs = executionTime,
              applicationId = Option(handle.getAppId),
              finalState = state.toString,
              errorMessage = Some(errorMsg)
            )
            
            activeJobs.remove(jobConfig.jobId)
            promise.success(result) // 使用success而不是failure，因为我们成功获得了结果
            
          case _ =>
            // 其他状态继续等待
        }
      }
      
      override def infoChanged(handle: SparkAppHandle): Unit = {
      // logger.debug(s"作业 ${jobConfig.jobName} 信息更新: AppId=${handle.getAppId}")
      }
    }
    
    appHandle.addListener(listener)
  }
  
  /**
   * 提交数据处理作业
   */
  def submitDataProcessingJob(
    inputPath: String,
    format: String,
    outputPath: Option[String] = None,
    master: String = "local[*]"
  ): Future[SparkJobResult] = {
    
    val jobId = s"data-processing-${System.currentTimeMillis()}"
    val jobName = s"DataProcessing-${LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))}"
    
    val args = Seq(
      "--input", inputPath,
      "--format", format
    ) ++ outputPath.toSeq.flatMap(path => Seq("--output", path))
    
    val jobConfig = SparkJobConfig(
      jobId = jobId,
      jobName = jobName,
      mainClass = "com.framework.processing.SparkProcessorApp",
      jarPath = getCurrentJarPath(),
      master = master,
      args = args,
      sparkConf = getDefaultSparkConf(),
      outputDir = config.getString("spark.output-dir")
    )
    
    submitBatchJob(jobConfig)
  }
  
  /**
   * 获取默认Spark配置
   */
  private def getDefaultSparkConf(): Map[String, String] = {
    try {
      val sparkConfig = config.getConfig("spark")
      Map(
        "spark.executor.memory" -> sparkConfig.getString("executor.memory"),
        "spark.executor.cores" -> sparkConfig.getInt("executor.cores").toString,
        "spark.driver.memory" -> sparkConfig.getString("driver.memory"),
        "spark.serializer" -> "org.apache.spark.serializer.KryoSerializer",
        "spark.sql.adaptive.enabled" -> "true",
        "spark.sql.adaptive.coalescePartitions.enabled" -> "true"
      )
    } catch {
      case e: Exception =>
      // logger.warn(s"无法加载Spark配置，使用默认值: ${e.getMessage}")
        Map(
          "spark.executor.memory" -> "2g",
          "spark.executor.cores" -> "2",
          "spark.driver.memory" -> "1g",
          "spark.serializer" -> "org.apache.spark.serializer.KryoSerializer"
        )
    }
  }
  
  /**
   * 取消作业
   */
  def killJob(jobId: String): Boolean = {
    activeJobs.get(jobId) match {
      case Some(handle) =>
        Try {
          handle.kill()
          activeJobs.remove(jobId)
      // logger.info(s"作业 $jobId 已取消")
          true
        }.getOrElse {
      // logger.error(s"取消作业 $jobId 失败")
          false
        }
      case None =>
      // logger.warn(s"作业 $jobId 不存在或已完成")
        false
    }
  }
  
  /**
   * 获取作业状态
   */
  def getJobStatus(jobId: String): Option[String] = {
    activeJobs.get(jobId).map(_.getState.toString)
  }
  
  /**
   * 获取所有活跃作业
   */
  def getActiveJobs: Map[String, String] = {
    activeJobs.map { case (jobId, handle) =>
      jobId -> handle.getState.toString
    }.toMap
  }
  
  /**
   * 等待所有作业完成
   */
  def waitForAllJobs(timeoutSeconds: Long = 300): Boolean = {
    val endTime = System.currentTimeMillis() + timeoutSeconds * 1000
    
    while (activeJobs.nonEmpty && System.currentTimeMillis() < endTime) {
      Thread.sleep(1000)
    }
    
    activeJobs.isEmpty
  }
  
  /**
   * 获取Spark Home路径
   */
  private def getSparkHome: String = {
    // 尝试从配置获取
    Try(config.getString("spark.home")).getOrElse {
      // 尝试从环境变量获取
      sys.env.getOrElse("SPARK_HOME", {
      // logger.warn("未设置SPARK_HOME，使用当前路径")
        System.getProperty("user.dir")
      })
    }
  }
  
  /**
   * 获取当前JAR路径
   */
  private def getCurrentJarPath(): String = {
    Try {
      val jarPath = getClass.getProtectionDomain.getCodeSource.getLocation.getPath
      if (jarPath.endsWith(".jar")) {
        jarPath
      } else {
        // 开发模式，构建一个假的JAR路径
        "./target/scala-2.12/hybrid-data-processing-framework_2.12-0.1.0-SNAPSHOT.jar"
      }
    }.getOrElse("./target/scala-2.12/hybrid-data-processing-framework_2.12-0.1.0-SNAPSHOT.jar")
  }
  
  /**
   * 关闭作业提交器
   */
  def shutdown(): Unit = {
      // logger.info("关闭Spark作业提交器")
    
    // 等待所有作业完成
    if (!waitForAllJobs(30)) {
      // logger.warn("部分作业未在超时时间内完成，强制取消")
      activeJobs.keys.foreach(killJob)
    }
    
    // ExecutionContext不需要显式关闭
  }
}

/**
 * Spark作业配置
 */
case class SparkJobConfig(
  jobId: String,
  jobName: String,
  mainClass: String,
  jarPath: String,
  master: String = "local[*]",
  args: Seq[String] = Seq.empty,
  sparkConf: Map[String, String] = Map.empty,
  env: Map[String, String] = Map.empty,
  outputDir: String = "./output",
  redirectOutput: Boolean = true
)

/**
 * Spark作业结果
 */
case class SparkJobResult(
  jobId: String,
  jobName: String,
  success: Boolean,
  executionTimeMs: Long,
  applicationId: Option[String],
  finalState: String,
  errorMessage: Option[String] = None
) {
  
  /**
   * 获取结果摘要
   */
  def getSummary: String = {
    val appIdText = applicationId.map(id => s" (AppId: $id)").getOrElse("")
    if (success) {
      s"作业 $jobName 执行成功$appIdText, 耗时 ${executionTimeMs}ms, 最终状态: $finalState"
    } else {
      s"作业 $jobName 执行失败$appIdText, 耗时 ${executionTimeMs}ms, 错误: ${errorMessage.getOrElse("未知")}"
    }
  }
}

/**
 * SparkJobSubmitter伴生对象
 */
object SparkJobSubmitter extends LazyLogging {
  
  /**
   * 创建作业提交器实例
   */
  def apply(config: Config = ConfigFactory.load()): SparkJobSubmitter = {
    new SparkJobSubmitter(config)
  }
  
  /**
   * 快速提交数据处理作业
   */
  def quickSubmit(
    inputPath: String,
    format: String,
    outputPath: Option[String] = None
  ): Future[SparkJobResult] = {
    val submitter = new SparkJobSubmitter()
    submitter.submitDataProcessingJob(inputPath, format, outputPath)
  }
}