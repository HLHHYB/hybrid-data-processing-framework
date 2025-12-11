package com.framework.delegation

import com.framework.ingestion.{DataParserFactory, HDFSStorageInterface}
import com.typesafe.scalalogging.LazyLogging
import com.typesafe.config.{Config, ConfigFactory}
import scala.util.{Try, Success, Failure}
import scala.collection.mutable.ListBuffer
import java.io.File
import java.nio.file.{Files, Paths}
import java.util.regex.Pattern

/**
 * 工作负载分类器
 * 负责分析输入数据特征，计算文件大小，评估处理复杂度
 */
class WorkloadClassifier(config: Config = ConfigFactory.load()) extends LazyLogging {
  
  private val hdfsInterface = if (config.hasPath("hdfs.namenode")) {
    Some(HDFSStorageInterface.fromConfig(config))
  } else {
    None
  }
  
  // 复杂度评估模式
  private val complexPatterns = initComplexPatterns()
  
  // SQL关键词模式
  private val sqlPatterns = initSqlPatterns()
  
  // 大小阈值配置
  private val sizeThresholds = loadSizeThresholds()
  
  /**
   * 初始化复杂度评估模式
   */
  private def initComplexPatterns(): List[Pattern] = {
    List(
      // SQL复杂操作
      Pattern.compile("(?i)\\b(join|inner\\s+join|left\\s+join|right\\s+join|full\\s+join)\\b"),
      Pattern.compile("(?i)\\b(group\\s+by|order\\s+by|having)\\b"),
      Pattern.compile("(?i)\\b(window|partition\\s+by|row_number|rank|dense_rank)\\b"),
      Pattern.compile("(?i)\\b(union|intersect|except|with\\s+recursive)\\b"),
      
      // 数据转换操作
      Pattern.compile("(?i)\\b(aggregate|reduce|fold|collect)\\b"),
      Pattern.compile("(?i)\\b(pivot|unpivot|transpose)\\b"),
      Pattern.compile("(?i)\\b(distinct|unique|deduplicate)\\b"),
      
      // 机器学习和分析
      Pattern.compile("(?i)\\b(ml\\.|mllib\\.|machine\\s+learning)\\b"),
      Pattern.compile("(?i)\\b(regression|classification|clustering|recommendation)\\b"),
      Pattern.compile("(?i)\\b(correlation|covariance|statistics)\\b"),
      
      // 图计算
      Pattern.compile("(?i)\\b(graph|vertex|edge|pagerank|connected\\s+components)\\b")
    )
  }
  
  /**
   * 初始化SQL模式
   */
  private def initSqlPatterns(): Map[String, Pattern] = {
    Map(
      "select" -> Pattern.compile("(?i)\\bselect\\b"),
      "insert" -> Pattern.compile("(?i)\\binsert\\b"),
      "update" -> Pattern.compile("(?i)\\bupdate\\b"),
      "delete" -> Pattern.compile("(?i)\\bdelete\\b"),
      "create" -> Pattern.compile("(?i)\\bcreate\\s+(table|view|index)\\b"),
      "drop" -> Pattern.compile("(?i)\\bdrop\\s+(table|view|index)\\b"),
      "alter" -> Pattern.compile("(?i)\\balter\\s+table\\b")
    )
  }
  
  /**
   * 加载大小阈值配置
   */
  private def loadSizeThresholds(): Map[String, Long] = {
    try {
      Map(
        "small" -> config.getLong("delegation.size-thresholds.small-file"),
        "medium" -> config.getLong("delegation.size-thresholds.medium-file"), 
        "large" -> config.getLong("delegation.size-thresholds.large-file"),
        "huge" -> config.getLong("delegation.size-thresholds.huge-file")
      )
    } catch {
      case _: Exception =>
        // 使用默认值
        Map(
          "small" -> 10485760L,      // 10MB
          "medium" -> 104857600L,    // 100MB
          "large" -> 1073741824L,    // 1GB
          "huge" -> 10737418240L     // 10GB
        )
    }
  }
  
  /**
   * 分类工作负载特征
   * 
   * @param inputPath 输入路径（可以是HDFS路径或本地路径）
   * @param sqlQuery 可选的SQL查询字符串
   * @param latencyHint 延迟提示（秒）
   * @param urgencyHint 紧急度提示
   * @return 任务特征
   */
  def classify(
    inputPath: String, 
    sqlQuery: Option[String] = None,
    latencyHint: Option[Int] = None,
    urgencyHint: Option[String] = None
  ): TaskCharacteristics = {
    
    import com.framework.utils.{LoggerUtil, ProgressBar}
    
    LoggerUtil.withTimer("WorkloadClassifier", "Classify") {
      LoggerUtil.info("WorkloadClassifier", "Classify", s"开始分类工作负载: $inputPath")
      LoggerUtil.debug("WorkloadClassifier", "Classify", s"输入参数 - SQL查询: ${sqlQuery.getOrElse("无")}, 延迟提示: ${latencyHint.getOrElse("无")}, 紧急度提示: ${urgencyHint.getOrElse("无")}")
      
      val progressBar = new ProgressBar(6, "工作负载分析")
      
      Try {
        // 步骤 1: 计算数据大小
        progressBar.update(1, "计算数据大小")
        val dataSize = LoggerUtil.withTimer("WorkloadClassifier", "CalculateSize") {
          calculateDataSize(inputPath)
        }
        LoggerUtil.info("WorkloadClassifier", "DataSize", s"数据大小: ${formatSize(dataSize)} (${dataSize} bytes)")
        
        // 步骤 2: 评估复杂度
        progressBar.update(2, "评估处理复杂度")
        val isComplex = LoggerUtil.withTimer("WorkloadClassifier", "EvaluateComplexity") {
          evaluateComplexity(inputPath, sqlQuery)
        }
        LoggerUtil.info("WorkloadClassifier", "Complexity", s"复杂转换: $isComplex")
        
        // 步骤 3: 推断延迟要求
        progressBar.update(3, "推断延迟要求")
        val latencyRequired = LoggerUtil.withTimer("WorkloadClassifier", "InferLatency") {
          inferLatencyRequirement(dataSize, isComplex, latencyHint)
        }
        LoggerUtil.info("WorkloadClassifier", "Latency", s"延迟要求: ${latencyRequired}s")
        
        // 步骤 4: 推断紧急程度
        progressBar.update(4, "推断紧急程度")
        val urgency = LoggerUtil.withTimer("WorkloadClassifier", "InferUrgency") {
          inferUrgency(dataSize, latencyRequired, isComplex, urgencyHint)
        }
        LoggerUtil.info("WorkloadClassifier", "Urgency", s"紧急程度: $urgency")
        
        // 步骤 5: 推断处理类型
        progressBar.update(5, "推断处理类型")
        val processingType = LoggerUtil.withTimer("WorkloadClassifier", "InferProcessingType") {
          inferProcessingType(inputPath, sqlQuery, latencyRequired)
        }
        LoggerUtil.info("WorkloadClassifier", "ProcessingType", s"处理类型: $processingType")
        
        // 步骤 6: 检查集群状态
        progressBar.update(6, "检查集群状态")
        val (sparkBusy, flinkBusy) = LoggerUtil.withTimer("WorkloadClassifier", "CheckClusterStatus") {
          checkClusterStatus()
        }
        LoggerUtil.info("WorkloadClassifier", "ClusterStatus", s"Spark繁忙: $sparkBusy, Flink繁忙: $flinkBusy")
        
        progressBar.complete("工作负载分析完成")
        
        val characteristics = TaskCharacteristics(
          dataSize = dataSize,
          latencyRequired = latencyRequired,
          isComplexTransform = isComplex,
          urgency = urgency,
          processingType = processingType,
          sparkClusterBusy = sparkBusy,
          flinkClusterBusy = flinkBusy
        )
        
        LoggerUtil.info("WorkloadClassifier", "Result", s"工作负载分类完成: ${characteristics.getReadableDataSize}, 延迟等级: ${characteristics.getLatencyLevel}")
        LoggerUtil.debug("WorkloadClassifier", "ResultDetail", s"完整结果: $characteristics")
        
        characteristics
        
      } match {
        case Success(result) => result
        case Failure(exception) =>
          progressBar.fail(s"分析失败: ${exception.getMessage}")
          LoggerUtil.error("WorkloadClassifier", "ClassifyError", s"工作负载分类失败: ${exception.getMessage}", Some(exception))
          
          // 返回默认特征
          val defaultCharacteristics = TaskCharacteristics(
            dataSize = 0L,
            latencyRequired = 300,
            isComplexTransform = false,
            urgency = "medium",
            processingType = "batch"
          )
          LoggerUtil.warn("WorkloadClassifier", "DefaultResult", s"使用默认特征: $defaultCharacteristics")
          defaultCharacteristics
      }
    }
  }
  
  /**
   * 简化版分类方法（向后兼容）
   */
  def classify(inputPath: String): TaskCharacteristics = {
    classify(inputPath, None, None, None)
  }
  
  /**
   * 计算数据大小
   */
  private def calculateDataSize(inputPath: String): Long = {
    try {
      if (inputPath.startsWith("hdfs://")) {
        calculateHdfsSize(inputPath)
      } else {
        calculateLocalSize(inputPath)
      }
    } catch {
      case e: Exception =>
      // logger.warn(s"无法计算数据大小: $inputPath, 错误: ${e.getMessage}")
        0L
    }
  }
  
  /**
   * 计算HDFS文件/目录大小
   */
  private def calculateHdfsSize(hdfsPath: String): Long = {
    hdfsInterface match {
      case Some(hdfs) =>
        if (hdfs.exists(hdfsPath)) {
          val fileInfo = hdfs.getFileInfo(hdfsPath)
          fileInfo.get("length").asInstanceOf[Long]
        } else {
      // logger.warn(s"HDFS路径不存在: $hdfsPath")
          0L
        }
      case None =>
      // logger.warn("HDFS接口未初始化")
        0L
    }
  }
  
  /**
   * 计算本地文件/目录大小
   */
  private def calculateLocalSize(localPath: String): Long = {
    val path = Paths.get(localPath)
    
    if (!Files.exists(path)) {
      // logger.warn(s"本地路径不存在: $localPath")
      return 0L
    }
    
    if (Files.isRegularFile(path)) {
      Files.size(path)
    } else if (Files.isDirectory(path)) {
      calculateDirectorySize(new File(localPath))
    } else {
      0L
    }
  }
  
  /**
   * 递归计算目录大小
   */
  private def calculateDirectorySize(directory: File): Long = {
    var size = 0L
    
    def traverse(file: File): Unit = {
      if (file.isFile) {
        size += file.length()
      } else if (file.isDirectory) {
        val children = file.listFiles()
        if (children != null) {
          children.foreach(traverse)
        }
      }
    }
    
    traverse(directory)
    size
  }
  
  /**
   * 评估处理复杂度
   */
  private def evaluateComplexity(inputPath: String, sqlQuery: Option[String]): Boolean = {
    var complexityScore = 0
    
    // 基于SQL查询评估复杂度
    sqlQuery.foreach { query =>
      complexityScore += evaluateSqlComplexity(query)
    }
    
    // 基于文件路径评估复杂度
    complexityScore += evaluatePathComplexity(inputPath)
    
    // 基于文件内容评估复杂度（如果可能）
    complexityScore += evaluateContentComplexity(inputPath)
    
      // logger.debug(s"复杂度评分: $complexityScore")
    
    // 复杂度阈值
    complexityScore >= 3
  }
  
  /**
   * 评估SQL查询复杂度
   */
  private def evaluateSqlComplexity(sqlQuery: String): Int = {
    var score = 0
    val query = sqlQuery.toLowerCase
    
    // 检查复杂操作模式
    complexPatterns.foreach { pattern =>
      if (pattern.matcher(query).find()) {
        score += 1
      }
    }
    
    // 检查嵌套查询
    if (query.count(_ == '(') >= 2) score += 1
    
    // 检查多表操作
    val fromCount = "\\bfrom\\b".r.findAllIn(query).length
    if (fromCount >= 2) score += 1
    
    // 检查聚合函数
    val aggFunctions = List("sum", "count", "avg", "max", "min", "stddev")
    aggFunctions.foreach { func =>
      if (query.contains(func)) score += 1
    }
    
    score
  }
  
  /**
   * 评估路径复杂度
   */
  private def evaluatePathComplexity(inputPath: String): Int = {
    var score = 0
    
    // 多个文件或目录
    if (inputPath.contains("*") || inputPath.contains(",")) score += 1
    
    // 深层目录结构
    val depth = inputPath.count(_ == '/')
    if (depth >= 5) score += 1
    
    // 特殊文件格式
    val complexFormats = List("parquet", "orc", "avro", "delta")
    complexFormats.foreach { format =>
      if (inputPath.toLowerCase.contains(format)) score += 1
    }
    
    score
  }
  
  /**
   * 评估内容复杂度
   */
  private def evaluateContentComplexity(inputPath: String): Int = {
    var score = 0
    
    try {
      // 尝试读取文件样本来分析复杂度
      val sampleContent = getSampleContent(inputPath)
      
      sampleContent.foreach { content =>
        // 检查JSON/XML复杂度
        if (content.count(_ == '{') >= 3 || content.count(_ == '<') >= 3) score += 1
        
        // 检查嵌套结构
        if (content.contains("nested") || content.contains("array") || content.contains("list")) score += 1
        
        // 检查数据格式复杂度
        val parser = DataParserFactory.detectAndGetParser(content)
        parser.parserType match {
          case "JSON" if content.length > 1000 => score += 1
          case "CSV" if content.count(_ == ',') >= 10 => score += 1
          case "AVRO" => score += 1
          case _ =>
        }
      }
      
    } catch {
      case e: Exception =>
      // logger.debug(s"无法分析内容复杂度: ${e.getMessage}")
    }
    
    score
  }
  
  /**
   * 获取文件内容样本
   */
  private def getSampleContent(inputPath: String): Option[String] = {
    try {
      if (inputPath.startsWith("hdfs://")) {
        hdfsInterface.flatMap { hdfs =>
          Try {
            val content = hdfs.readFile(inputPath)
            Some(content.take(1024)) // 取前1KB作为样本
          }.getOrElse(None)
        }
      } else {
        val path = Paths.get(inputPath)
        if (Files.exists(path) && Files.isRegularFile(path)) {
          // 只读取前1024字节，避免内存溢出
          val buffer = new Array[Byte](1024)
          val stream = Files.newInputStream(path)
          try {
            val bytesRead = stream.read(buffer)
            if (bytesRead > 0) {
              Some(new String(buffer.take(bytesRead), "UTF-8"))
            } else {
              None
            }
          } finally {
            stream.close()
          }
        } else {
          None
        }
      }
    } catch {
      case _: Exception => None
    }
  }
  
  /**
   * 推断延迟要求
   */
  private def inferLatencyRequirement(
    dataSize: Long, 
    isComplex: Boolean, 
    hint: Option[Int]
  ): Int = {
    
    // 如果有明确提示，优先使用
    hint match {
      case Some(latency) if latency > 0 => return latency
      case _ =>
    }
    
    // 基于数据大小和复杂度推断
    val baseLatency = dataSize match {
      case size if size < sizeThresholds("small") => 30      // 小文件：30秒
      case size if size < sizeThresholds("medium") => 120    // 中文件：2分钟  
      case size if size < sizeThresholds("large") => 600     // 大文件：10分钟
      case _ => 1800                                          // 巨大文件：30分钟
    }
    
    // 复杂转换增加延迟
    val complexityMultiplier = if (isComplex) 2.0 else 1.0
    
    (baseLatency * complexityMultiplier).toInt
  }
  
  /**
   * 推断紧急程度
   */
  private def inferUrgency(
    dataSize: Long,
    latencyRequired: Int, 
    isComplex: Boolean,
    hint: Option[String]
  ): String = {
    
    // 如果有明确提示，优先使用
    hint match {
      case Some(urgency) if List("high", "medium", "low").contains(urgency.toLowerCase) => 
        return urgency.toLowerCase
      case _ =>
    }
    
    // 基于延迟要求推断紧急程度
    latencyRequired match {
      case latency if latency <= 60 => "high"      // 1分钟内：高优先级
      case latency if latency <= 300 => "medium"   // 5分钟内：中优先级
      case _ => "low"                               // 超过5分钟：低优先级
    }
  }
  
  /**
   * 推断处理类型
   */
  private def inferProcessingType(
    inputPath: String,
    sqlQuery: Option[String],
    latencyRequired: Int
  ): String = {
    
    // 基于延迟要求判断
    if (latencyRequired <= 30) {
      return "stream"
    }
    
    // 基于路径特征判断
    val streamKeywords = List("stream", "kafka", "real-time", "rt")
    streamKeywords.foreach { keyword =>
      if (inputPath.toLowerCase.contains(keyword)) {
        return "stream"
      }
    }
    
    // 基于SQL查询判断
    sqlQuery.foreach { query =>
      val lowerQuery = query.toLowerCase
      if (lowerQuery.contains("window") || lowerQuery.contains("stream")) {
        return "stream"
      }
    }
    
    // 默认为批处理
    "batch"
  }
  
  /**
   * 检查集群状态
   */
  private def checkClusterStatus(): (Boolean, Boolean) = {
    try {
      // 这里应该调用实际的集群监控API
      // 目前返回模拟状态
      val sparkBusy = checkSparkClusterStatus()
      val flinkBusy = checkFlinkClusterStatus()
      
      (sparkBusy, flinkBusy)
    } catch {
      case e: Exception =>
      // logger.warn(s"集群状态检查失败: ${e.getMessage}")
        (false, false)
    }
  }
  
  /**
   * 检查Spark集群状态
   */
  private def checkSparkClusterStatus(): Boolean = {
    try {
      // 模拟集群状态检查
      // 在实际实现中，这里应该调用Spark集群API
      val cpuThreshold = config.getDouble("delegation.cluster-status.spark.max-cpu-usage")
      val memThreshold = config.getDouble("delegation.cluster-status.spark.max-memory-usage")
      
      // 模拟当前使用率（实际中应从监控系统获取）
      val currentCpuUsage = scala.util.Random.nextDouble() * 100
      val currentMemUsage = scala.util.Random.nextDouble() * 100
      
      currentCpuUsage > cpuThreshold || currentMemUsage > memThreshold
      
    } catch {
      case _: Exception => false
    }
  }
  
  /**
   * 检查Flink集群状态
   */
  private def checkFlinkClusterStatus(): Boolean = {
    try {
      // 模拟集群状态检查
      val cpuThreshold = config.getDouble("delegation.cluster-status.flink.max-cpu-usage")
      val memThreshold = config.getDouble("delegation.cluster-status.flink.max-memory-usage")
      
      val currentCpuUsage = scala.util.Random.nextDouble() * 100
      val currentMemUsage = scala.util.Random.nextDouble() * 100
      
      currentCpuUsage > cpuThreshold || currentMemUsage > memThreshold
      
    } catch {
      case _: Exception => false
    }
  }
  
  /**
   * 格式化文件大小
   */
  private def formatSize(bytes: Long): String = {
    val gb = 1024 * 1024 * 1024L
    val mb = 1024 * 1024L
    val kb = 1024L
    
    if (bytes >= gb) {
      f"${bytes.toDouble / gb}%.2f GB"
    } else if (bytes >= mb) {
      f"${bytes.toDouble / mb}%.2f MB"
    } else if (bytes >= kb) {
      f"${bytes.toDouble / kb}%.2f KB"
    } else {
      s"$bytes bytes"
    }
  }
  
  /**
   * 获取分类统计信息
   */
  def getClassificationStatistics: Map[String, Any] = {
    Map(
      "sizeThresholds" -> sizeThresholds,
      "complexPatternCount" -> complexPatterns.size,
      "sqlPatternCount" -> sqlPatterns.size,
      "hdfsEnabled" -> hdfsInterface.isDefined,
      "configLoaded" -> config.hasPath("delegation")
    )
  }
  
  /**
   * 关闭资源
   */
  def close(): Unit = {
    hdfsInterface.foreach(_.close())
  }
}

/**
 * WorkloadClassifier伴生对象
 */
object WorkloadClassifier extends LazyLogging {
  
  /**
   * 创建工作负载分类器实例
   */
  def apply(): WorkloadClassifier = {
    new WorkloadClassifier()
  }
  
  /**
   * 从配置创建工作负载分类器实例
   */
  def fromConfig(config: Config): WorkloadClassifier = {
    new WorkloadClassifier(config)
  }
  
  /**
   * 快速分类方法（静态）
   */
  def quickClassify(inputPath: String): TaskCharacteristics = {
    val classifier = new WorkloadClassifier()
    try {
      classifier.classify(inputPath)
    } finally {
      classifier.close()
    }
  }
}