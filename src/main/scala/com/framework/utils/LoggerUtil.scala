package com.framework.utils

import com.typesafe.config.{Config, ConfigFactory}
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import scala.util.{Failure, Success, Try}

/**
 * 统一日志工具类
 * 提供格式化的日志输出功能，支持不同日志级别
 */
object LoggerUtil {
  
  // 日志级别枚举
  sealed trait LogLevel {
    def name: String
    def priority: Int
  }
  
  case object DEBUG extends LogLevel {
    val name = "DEBUG"
    val priority = 0
  }
  
  case object INFO extends LogLevel {
    val name = "INFO"
    val priority = 1
  }
  
  case object WARN extends LogLevel {
    val name = "WARN"
    val priority = 2
  }
  
  case object ERROR extends LogLevel {
    val name = "ERROR"
    val priority = 3
  }
  
  // 颜色常量
  private val RESET = "\u001B[0m"
  private val RED = "\u001B[31m"
  private val GREEN = "\u001B[32m"
  private val YELLOW = "\u001B[33m"
  private val BLUE = "\u001B[34m"
  private val CYAN = "\u001B[36m"
  private val WHITE = "\u001B[37m"
  
  // 配置加载
  private val config: Config = Try(ConfigFactory.load()) match {
    case Success(c) => c
    case Failure(_) => ConfigFactory.empty()
  }
  
  // 从配置文件读取日志级别
  private val configuredLevel: LogLevel = {
    Try(config.getString("log.level")) match {
      case Success(level) => level.toUpperCase match {
        case "DEBUG" => DEBUG
        case "INFO" => INFO
        case "WARN" => WARN
        case "ERROR" => ERROR
        case _ => INFO
      }
      case Failure(_) => INFO
    }
  }
  
  // 时间格式化器
  private val timeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")
  
  /**
   * 检查是否应该打印指定级别的日志
   */
  private def shouldLog(level: LogLevel): Boolean = {
    level.priority >= configuredLevel.priority
  }
  
  /**
   * 格式化日志消息
   */
  private def formatMessage(level: LogLevel, module: String, step: String, message: String): String = {
    val timestamp = LocalDateTime.now().format(timeFormatter)
    val color = level match {
      case DEBUG => CYAN
      case INFO => WHITE
      case WARN => YELLOW
      case ERROR => RED
    }
    
    s"$color[$timestamp][${level.name}][$module][$step] $message$RESET"
  }
  
  /**
   * 打印 DEBUG 日志
   */
  def debug(module: String, step: String, message: String): Unit = {
    if (shouldLog(DEBUG)) {
      println(formatMessage(DEBUG, module, step, message))
    }
  }
  
  /**
   * 打印 INFO 日志
   */
  def info(module: String, step: String, message: String): Unit = {
    if (shouldLog(INFO)) {
      println(formatMessage(INFO, module, step, message))
    }
  }
  
  /**
   * 打印 WARN 日志
   */
  def warn(module: String, step: String, message: String): Unit = {
    if (shouldLog(WARN)) {
      println(formatMessage(WARN, module, step, message))
    }
  }
  
  /**
   * 打印 ERROR 日志
   */
  def error(module: String, step: String, message: String): Unit = {
    if (shouldLog(ERROR)) {
      println(formatMessage(ERROR, module, step, message))
    }
  }
  
  /**
   * 打印带异常的 ERROR 日志
   */
  def error(module: String, step: String, message: String, exception: Throwable): Unit = {
    if (shouldLog(ERROR)) {
      println(formatMessage(ERROR, module, step, message))
      println(s"${RED}异常详情: ${exception.getMessage}$RESET")
      if (shouldLog(DEBUG)) {
        println(s"${RED}异常堆栈:$RESET")
        exception.printStackTrace()
      }
      
      // 生成建议处理方式
      val suggestion = generateSuggestion(exception)
      println(s"${YELLOW}建议处理: $suggestion$RESET")
    }
  }
  
  /**
   * 打印带可选异常的 ERROR 日志
   */
  def error(module: String, step: String, message: String, exception: Option[Throwable]): Unit = {
    exception match {
      case Some(ex) => error(module, step, message, ex)
      case None => error(module, step, message)
    }
  }
  
  /**
   * 执行代码块并计时
   */
  def withTimer[T](module: String, step: String)(block: => T): T = {
    info(module, step, "开始执行...")
    val startTime = System.currentTimeMillis()
    
    try {
      val result = block
      val endTime = System.currentTimeMillis()
      val duration = endTime - startTime
      info(module, step, s"执行完成，用时: ${duration}ms")
      result
    } catch {
      case ex: Throwable =>
        val endTime = System.currentTimeMillis()
        val duration = endTime - startTime
        error(module, step, s"执行失败，用时: ${duration}ms", ex)
        throw ex
    }
  }
  
  /**
   * 模块开始标记
   */
  def moduleStart(module: String): Unit = {
    println(s"$GREEN[START][$module] 开始执行...$RESET")
  }
  
  /**
   * 模块完成标记
   */
  def moduleEnd(module: String, duration: Long): Unit = {
    println(s"$GREEN[DONE][$module] 用时: ${duration}ms$RESET")
  }
  
  /**
   * 打印分隔线
   */
  def separator(title: String = ""): Unit = {
    val line = "=" * 60
    if (title.nonEmpty) {
      val padding = (60 - title.length - 2) / 2
      val leftPad = "=" * padding
      val rightPad = "=" * (60 - title.length - 2 - padding)
      println(s"$BLUE$leftPad $title $rightPad$RESET")
    } else {
      println(s"$BLUE$line$RESET")
    }
  }
  
  /**
   * 生成异常处理建议
   */
  private def generateSuggestion(exception: Throwable): String = {
    exception match {
      case _: java.io.FileNotFoundException => 
        "检查文件路径是否正确，确保文件存在"
      case _: java.net.ConnectException => 
        "检查网络连接，确保目标服务正在运行"
      case _: java.lang.OutOfMemoryError => 
        "增加JVM堆内存大小，或优化数据处理逻辑"
      case _: java.util.concurrent.TimeoutException => 
        "增加超时时间，或检查网络/服务响应速度"
      case _: java.lang.ClassNotFoundException => 
        "检查依赖库是否正确添加到classpath"
      case _: java.sql.SQLException => 
        "检查数据库连接配置和SQL语句"
      case ex if ex.getMessage != null && ex.getMessage.contains("Kafka") => 
        "检查Kafka服务状态和配置"
      case ex if ex.getMessage != null && ex.getMessage.contains("Spark") => 
        "检查Spark集群状态和配置"
      case ex if ex.getMessage != null && ex.getMessage.contains("Flink") => 
        "检查Flink集群状态和配置"
      case _ => 
        "查看详细错误信息和堆栈跟踪，检查相关配置"
    }
  }
  
  /**
   * 打印系统信息
   */
  def printSystemInfo(): Unit = {
    separator("系统信息")
    info("System", "Info", s"Java版本: ${System.getProperty("java.version")}")
    info("System", "Info", s"操作系统: ${System.getProperty("os.name")}")
    info("System", "Info", s"可用内存: ${Runtime.getRuntime.maxMemory() / 1024 / 1024}MB")
    info("System", "Info", s"CPU核心数: ${Runtime.getRuntime.availableProcessors()}")
    separator()
  }
  
  /**
   * 打印框架启动信息
   */
  def printFrameworkStart(configPath: String, inputPath: String, outputPath: String, sparkConfig: String, flinkConfig: String): Unit = {
    val timestamp = LocalDateTime.now().format(timeFormatter)
    println(s"""
${GREEN}==== Framework Start ====${RESET}
配置文件路径：$configPath
输入路径：$inputPath
输出路径：$outputPath
Spark 配置：$sparkConfig
Flink 配置：$flinkConfig
当前时间：$timestamp
${GREEN}============================${RESET}
    """)
  }
  
  /**
   * 打印框架结束总结
   */
  def printFrameworkSummary(successModules: Int, failedModules: Int, totalTime: Long, outputFiles: List[String], errorModules: List[String]): Unit = {
    val timestamp = LocalDateTime.now().format(timeFormatter)
    val status = if (failedModules == 0) s"${GREEN}SUCCESS${RESET}" else s"${RED}FAILED${RESET}"
    
    println(s"""
${GREEN}==== Framework Summary ====${RESET}
状态: $status
成功模块：$successModules 个
失败模块：$failedModules 个
总耗时：${totalTime / 1000.0} 秒
输出文件：${outputFiles.mkString(", ")}
${if (errorModules.nonEmpty) s"错误模块：${errorModules.mkString(", ")}" else ""}
完成时间：$timestamp
${GREEN}================================${RESET}
    """)
  }
  
  /**
   * 打印测试开始信息
   */
  def printTestStart(testClass: String): Unit = {
    println(s"${CYAN}[TEST-START]${RESET}[$testClass]")
  }
  
  /**
   * 打印测试步骤
   */
  def printTestStep(testClass: String, step: String, description: String): Unit = {
    println(s"${BLUE}[TEST]${RESET}[$testClass][$step] $description")
  }
  
  /**
   * 打印测试通过
   */
  def printTestPass(testClass: String, passedTests: Int): Unit = {
    println(s"${GREEN}[TEST-PASS]${RESET}[$testClass] 所有 $passedTests 个用例通过")
  }
  
  /**
   * 打印测试失败
   */
  def printTestFail(testClass: String, failedTests: Int, totalTests: Int): Unit = {
    println(s"${RED}[TEST-FAIL]${RESET}[$testClass] $failedTests/$totalTests 个用例失败")
  }
}