package com.framework

import com.framework.utils.{LoggerUtil, ProgressBar, TaskTracker}
import com.framework.delegation.{RuleEngine, WorkloadClassifier}
import com.framework.processing.EngineFactory
import com.typesafe.config.{Config, ConfigFactory}
import java.io.File
import scala.util.{Try, Success, Failure}

/**
 * 混合数据处理框架主应用程序
 * 整合所有组件，提供统一的处理入口
 */
object HybridFrameworkApp {
  
  def main(args: Array[String]): Unit = {
    val overallStartTime = System.currentTimeMillis()
    val taskTracker = new TaskTracker("HybridFrameworkApp")
    var successModules = 0
    var failedModules = 0
    val errorModules = scala.collection.mutable.ListBuffer[String]()
    val outputFiles = scala.collection.mutable.ListBuffer[String]()
    
    try {
      // 打印框架启动信息
      taskTracker.startPhase("初始化")
      LoggerUtil.printFrameworkStart(
        configPath = "application.conf",
        inputPath = if (args.nonEmpty) args(0) else "未指定",
        outputPath = "./output",
        sparkConfig = "local[*]",
        flinkConfig = "localhost:8081"
      )
      
      LoggerUtil.printSystemInfo()
      
      // 检查参数
      if (args.length == 0) {
        printUsage()
        return
      }
      
      // 解析参数
      val inputPath = args(0)
      val format = if (args.length > 1) args(1) else "auto"
      val processingType = if (args.length > 2) args(2) else "auto"
      
      LoggerUtil.info("Main", "Start", s"开始处理: $inputPath, 格式: $format, 类型: $processingType")
      
      // 使用进度条执行各个阶段
      val totalSteps = 6
      val progressBar = new ProgressBar(totalSteps, "框架执行流程")
      
      try {
        // 步骤 1: 加载配置
        taskTracker.startPhase("配置加载")
        progressBar.update(1, "加载配置文件")
        val config = LoggerUtil.withTimer("Main", "LoadConfig") {
          ConfigFactory.load()
        }
        LoggerUtil.info("Main", "Config", s"配置文件加载完成，包含 ${config.entrySet().size()} 个配置项")
        successModules += 1
        
        // 步骤 2: 初始化组件
        taskTracker.startPhase("组件初始化")
        progressBar.update(2, "初始化规则引擎和分类器")
        val (ruleEngine, classifier) = LoggerUtil.withTimer("Main", "InitComponents") {
          val re = new RuleEngine("rules.yaml")
          val wc = new WorkloadClassifier()
          LoggerUtil.info("Main", "Init", "规则引擎和工作负载分类器初始化完成")
          (re, wc)
        }
        successModules += 1
        
        // 步骤 3: 分类任务特征
        taskTracker.startPhase("任务分析")
        progressBar.update(3, "分析工作负载特征")
        val characteristics = LoggerUtil.withTimer("Main", "ClassifyWorkload") {
          val chars = classifier.classify(inputPath)
          LoggerUtil.info("Main", "Classify", 
            s"任务特征分析完成 - 数据大小: ${chars.dataSize} bytes, " +
            s"延迟要求: ${chars.latencyRequired}s, " +
            s"复杂转换: ${chars.isComplexTransform}, " +
            s"紧急程度: ${chars.urgency}")
          chars
        }
        successModules += 1
        
        // 步骤 4: 规则引擎决策
        taskTracker.startPhase("引擎选择")
        progressBar.update(4, "执行规则引擎决策")
        val engineChoice = LoggerUtil.withTimer("Main", "EngineDecision") {
          val decisionResult = ruleEngine.decide(characteristics)
          val choice = decisionResult.engine
          LoggerUtil.info("Main", "Decision", s"规则引擎决策完成，选择引擎: $choice")
          LoggerUtil.info("Main", "DecisionDetail", s"决策详情: ${decisionResult.reason}")
          choice
        }
        successModules += 1
        
        // 步骤 5: 创建并执行处理引擎
        taskTracker.startPhase("任务执行")
        progressBar.update(5, s"创建 $engineChoice 处理引擎")
        val (processor, jobId) = LoggerUtil.withTimer("Main", "CreateEngine") {
          val proc = EngineFactory.create(engineChoice)
          LoggerUtil.info("Main", "Engine", s"$engineChoice 处理引擎创建成功")
          
          val jobConfig = Map(
            "input.path" -> inputPath,
            "input.format" -> format,
            "processing.type" -> processingType,
            "engine.type" -> engineChoice
          )
          
          LoggerUtil.info("Main", "JobConfig", s"作业配置: ${jobConfig.mkString(", ")}")
          
          val jId = proc.submit(inputPath, jobConfig)
          LoggerUtil.info("Main", "Submit", s"作业已提交到 $engineChoice 引擎: $jId")
          (proc, jId)
        }
        
        // 监控作业执行状态
        LoggerUtil.info("Main", "Monitor", "开始监控作业执行状态...")
        var status = processor.getStatus(jobId)
        var monitorCount = 0
        val maxMonitorTime = 300 // 5分钟超时
        
        while ((status == "RUNNING" || status == "SUBMITTED") && monitorCount < maxMonitorTime) {
          Thread.sleep(2000)
          monitorCount += 2
          status = processor.getStatus(jobId)
          
          if (monitorCount % 10 == 0) { // 每20秒打印一次状态
            LoggerUtil.info("Main", "Monitor", s"作业状态: $status (已监控 ${monitorCount}s)")
          }
        }
        
        // 步骤 6: 处理结果
        progressBar.update(6, "处理执行结果")
        if (status == "COMPLETED") {
          LoggerUtil.info("Main", "Success", s"作业处理完成: $jobId，总监控时间: ${monitorCount}s")
          outputFiles += s"./output/$jobId"
          successModules += 1
        } else if (monitorCount >= maxMonitorTime) {
          LoggerUtil.warn("Main", "Timeout", s"作业监控超时: $jobId，当前状态: $status")
          errorModules += "TaskExecution(Timeout)"
          failedModules += 1
        } else {
          LoggerUtil.error("Main", "Failed", s"作业处理失败: $jobId, 最终状态: $status")
          errorModules += "TaskExecution(Failed)"
          failedModules += 1
        }
        
        progressBar.complete("框架执行完成")
        
        // 清理资源
        LoggerUtil.withTimer("Main", "Cleanup") {
          processor.stop()
          LoggerUtil.info("Main", "Cleanup", s"$engineChoice 引擎资源清理完成")
        }
        
      } catch {
        case ex: Throwable =>
          progressBar.fail(s"执行失败: ${ex.getMessage}")
          throw ex
      }
      
      taskTracker.complete()
      
    } catch {
      case ex: Throwable =>
        LoggerUtil.error("Main", "Error", s"应用程序执行失败: ${ex.getMessage}", Some(ex))
        val currentModule = taskTracker.currentPhase.getOrElse("Unknown")
        errorModules += currentModule
        failedModules += 1
        taskTracker.fail(ex.getMessage)
    } finally {
      // 打印框架执行总结
      val totalTime = System.currentTimeMillis() - overallStartTime
      LoggerUtil.printFrameworkSummary(
        successModules = successModules,
        failedModules = failedModules,
        totalTime = totalTime,
        outputFiles = outputFiles.toList,
        errorModules = errorModules.toList
      )
      
      // 如果有失败，设置退出码
      if (failedModules > 0) {
        System.exit(1)
      }
    }
  }
  

  
  private def printUsage(): Unit = {
    LoggerUtil.separator("使用说明")
    println("""
使用方法:
  sbt "run <输入路径> [数据格式] [处理类型]"
  
参数说明:
  输入路径    - 数据文件路径或 Kafka topic (如: kafka://topic-name)
  数据格式    - json, csv, avro (可选, 默认: auto)
  处理类型    - batch, stream, auto (可选, 默认: auto)
  
示例:
  sbt "run data/sales.csv csv batch"
  sbt "run kafka://events json stream" 
  sbt "run data/large-file.json"
    """)
    LoggerUtil.separator()
  }
}

