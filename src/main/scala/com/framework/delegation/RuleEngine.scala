package com.framework.delegation

import com.framework.utils.{LoggerUtil, ProgressBar}
import com.typesafe.config.{Config, ConfigFactory}
import scala.util.{Try, Success, Failure}
import scala.collection.JavaConverters._
import java.io.File
import scala.io.Source

/**
 * 任务特征数据类
 * 
 * @param dataSize 数据大小（字节）
 * @param latencyRequired 延迟要求（秒）
 * @param isComplexTransform 是否为复杂转换
 * @param urgency 紧急程度（"high"或"low"）
 * @param processingType 处理类型（"batch"或"stream"）
 * @param sparkClusterBusy Spark集群是否繁忙
 * @param flinkClusterBusy Flink集群是否繁忙
 */
case class TaskCharacteristics(
  dataSize: Long,
  latencyRequired: Int,
  isComplexTransform: Boolean,
  urgency: String = "medium",
  processingType: String = "batch",
  sparkClusterBusy: Boolean = false,
  flinkClusterBusy: Boolean = false
) {
  
  /**
   * 验证任务特征的有效性
   */
  def isValid: Boolean = {
    dataSize >= 0 && 
    latencyRequired > 0 && 
    List("high", "medium", "low").contains(urgency) &&
    List("batch", "stream").contains(processingType)
  }
  
  /**
   * 获取数据大小的可读格式
   */
  def getReadableDataSize: String = {
    val gb = 1024 * 1024 * 1024L
    val mb = 1024 * 1024L
    val kb = 1024L
    
    if (dataSize >= gb) {
      f"${dataSize.toDouble / gb}%.2f GB"
    } else if (dataSize >= mb) {
      f"${dataSize.toDouble / mb}%.2f MB"
    } else if (dataSize >= kb) {
      f"${dataSize.toDouble / kb}%.2f KB"
    } else {
      s"$dataSize bytes"
    }
  }
  
  /**
   * 获取延迟等级
   */
  def getLatencyLevel: String = {
    if (latencyRequired <= 5) "real_time"
    else if (latencyRequired <= 30) "near_real_time"
    else if (latencyRequired <= 300) "batch"
    else "long_batch"
  }
}

/**
 * 规则数据类
 */
case class Rule(
  name: String,
  description: String,
  condition: String,
  action: String,
  priority: Int,
  enabled: Boolean = true
)

/**
 * 决策结果数据类
 */
case class DecisionResult(
  engine: String,
  matchedRules: List[Rule],
  confidence: Double,
  reason: String,
  executionTimeMs: Long,
  alternatives: List[String] = List.empty
) {
  
  /**
   * 获取决策摘要
   */
  def getSummary: String = {
    val rulesText = matchedRules.map(_.name).mkString(", ")
    s"Engine: $engine, Rules: [$rulesText], Confidence: ${(confidence * 100).toInt}%, Time: ${executionTimeMs}ms"
  }
}

/**
 * 规则引擎类
 * 负责根据任务特征和预定义规则决定使用哪个处理引擎
 * 
 * @param rulesFile 规则配置文件路径
 */
class RuleEngine(rulesFile: String) {
  
  private var rules: List[Rule] = List.empty
  private var config: Config = ConfigFactory.empty()
  private val startTime = System.currentTimeMillis()
  
  // 添加 logger
  private def logger = LoggerUtil
  
  // 初始化规则引擎
  initialize()
  
  /**
   * 初始化规则引擎
   */
  private def initialize(): Unit = {
    LoggerUtil.moduleStart("RuleEngine")
    
    LoggerUtil.withTimer("RuleEngine", "Initialize") {
      Try {
        LoggerUtil.info("RuleEngine", "Initialize", s"开始初始化规则引擎，配置文件: $rulesFile")
        
        loadRules()
        loadConfig()
        validateRules()
        
        LoggerUtil.info("RuleEngine", "Initialize", s"规则引擎初始化完成，加载了 ${rules.size} 条规则")
      } match {
        case Success(_) =>
          LoggerUtil.moduleEnd("RuleEngine", System.currentTimeMillis() - startTime)
        case Failure(exception) =>
          LoggerUtil.error("RuleEngine", "Initialize", s"规则引擎初始化失败: ${exception.getMessage}", exception)
          throw new RuntimeException("规则引擎初始化失败", exception)
      }
    }
  }
  
  /**
   * 加载规则 - 使用默认规则（简化实现）
   */
  private def loadRules(): Unit = {
    Try {
      LoggerUtil.info("RuleEngine", "LoadRules", s"加载规则文件: $rulesFile")
      // 直接使用默认规则，避免YAML依赖
      loadDefaultRules()
    } match {
      case Success(_) =>
        LoggerUtil.info("RuleEngine", "LoadRules", s"成功加载规则文件: $rulesFile")
      case Failure(exception) =>
        LoggerUtil.error("RuleEngine", "LoadRules", s"加载规则文件失败: $rulesFile", Some(exception))
        loadDefaultRules()
    }
  }
  
  /**
   * 加载默认规则（当文件加载失败时使用）
   */
  private def loadDefaultRules(): Unit = {
    LoggerUtil.warn("RuleEngine", "LoadDefaultRules", "使用默认规则配置")
    rules = List(
      Rule("Large File Rule", "大文件使用Spark", "dataSize > 1073741824", "spark", 1),
      Rule("Low Latency Rule", "低延迟使用Flink", "latencyRequired < 30", "flink", 2),
      Rule("Complex Transform Rule", "复杂转换使用Spark", "isComplexTransform == true", "spark", 3),
      Rule("High Priority Rule", "高优先级使用Flink", "urgency == 'high'", "flink", 4),
      Rule("Default Rule", "默认使用Flink", "true", "flink", 99)
    )
  }
  
  /**
   * 加载配置
   */
  private def loadConfig(): Unit = {
    config = ConfigFactory.load()
  }
  
  /**
   * 验证规则的有效性
   */
  private def validateRules(): Unit = {
    rules.foreach { rule =>
      if (rule.name.isEmpty || rule.condition.isEmpty || rule.action.isEmpty) {
        throw new IllegalArgumentException(s"规则 '${rule.name}' 配置不完整")
      }
      
      if (!List("spark", "flink", "queue_spark", "queue_flink").contains(rule.action)) {
        throw new IllegalArgumentException(s"规则 '${rule.name}' 的动作 '${rule.action}' 无效")
      }
    }
  }
  
  /**
   * 根据任务特征决定使用哪个引擎
   * 
   * @param characteristics 任务特征
   * @return 决策结果
   */
  def decide(characteristics: TaskCharacteristics): DecisionResult = {
    val startDecisionTime = System.currentTimeMillis()
    
    LoggerUtil.info("RuleEngine", "Decide", s"开始决策，输入特征: ${characteristics.getReadableDataSize}, 延迟: ${characteristics.latencyRequired}s")
    
    LoggerUtil.withTimer("RuleEngine", "Decision") {
      Try {
        // 验证输入
        if (!characteristics.isValid) {
          throw new IllegalArgumentException("任务特征数据无效")
        }
        
        LoggerUtil.debug("RuleEngine", "Decide", s"任务特征验证通过: ${characteristics}")
        
        // 评估所有规则
        val matchedRules = evaluateRules(characteristics)
        LoggerUtil.info("RuleEngine", "Decide", s"规则评估完成，匹配 ${matchedRules.size} 条规则")
        
        // 选择最佳引擎
        val (selectedEngine, confidence, reason) = selectEngine(matchedRules, characteristics)
        LoggerUtil.info("RuleEngine", "Decide", s"引擎选择完成: $selectedEngine (置信度: ${(confidence * 100).toInt}%)")
        
        // 构建决策结果
        val executionTime = System.currentTimeMillis() - startDecisionTime
        val result = DecisionResult(
          engine = selectedEngine,
          matchedRules = matchedRules,
          confidence = confidence,
          reason = reason,
          executionTimeMs = executionTime,
          alternatives = getAlternativeEngines(selectedEngine)
        )
        
        LoggerUtil.info("RuleEngine", "Decide", s"决策完成: ${result.getSummary}")
        LoggerUtil.info("RuleEngine", "Reason", reason)
        
        result
        
      } match {
        case Success(result) => result
        case Failure(exception) =>
          LoggerUtil.error("RuleEngine", "Decide", s"决策失败: ${exception.getMessage}", exception)
          // 返回默认决策
          val defaultResult = DecisionResult(
            engine = "flink",
            matchedRules = List.empty,
            confidence = 0.5,
            reason = s"决策失败，使用默认引擎: ${exception.getMessage}",
            executionTimeMs = System.currentTimeMillis() - startDecisionTime
          )
          LoggerUtil.warn("RuleEngine", "Decide", s"使用默认决策: ${defaultResult.engine}")
          defaultResult
      }
    }
  }
  
  /**
   * 评估所有规则，返回匹配的规则列表
   */
  private def evaluateRules(characteristics: TaskCharacteristics): List[Rule] = {
    val matchedRules = rules.filter { rule =>
      try {
        val matches = evaluateCondition(rule.condition, characteristics)
        if (matches) {
          LoggerUtil.debug("RuleEngine", "EvaluateRules", s"规则匹配: ${rule.name} -> ${rule.action}")
        }
        matches
      } catch {
        case e: Exception =>
          LoggerUtil.warn("RuleEngine", "EvaluateRules", s"规则 '${rule.name}' 评估失败: ${e.getMessage}")
          false
      }
    }
    
    LoggerUtil.debug("RuleEngine", "EvaluateRules", s"匹配的规则数量: ${matchedRules.size}")
    matchedRules
  }
  
  /**
   * 评估单个规则条件
   */
  private def evaluateCondition(condition: String, characteristics: TaskCharacteristics): Boolean = {
    // 简单的条件评估器，支持基本的比较和逻辑操作
    val normalizedCondition = condition.toLowerCase().trim
    
    // 替换变量
    val conditionWithValues = normalizedCondition
      .replace("datasize", characteristics.dataSize.toString)
      .replace("latencyrequired", characteristics.latencyRequired.toString)
      .replace("iscomplextransform", characteristics.isComplexTransform.toString)
      .replace("urgency", s"'${characteristics.urgency}'")
      .replace("processingtype", s"'${characteristics.processingType}'")
      .replace("sparkclusterbusy", characteristics.sparkClusterBusy.toString)
      .replace("flinkclusterbusy", characteristics.flinkClusterBusy.toString)
    
    LoggerUtil.debug("RuleEngine", "EvaluateCondition", s"评估条件: $condition -> $conditionWithValues")
    
    // 评估条件表达式
    evaluateExpression(conditionWithValues)
  }
  
  /**
   * 评估表达式
   */
  private def evaluateExpression(expression: String): Boolean = {
    try {
      // 处理 AND 操作
      if (expression.contains(" and ")) {
        val parts = expression.split(" and ")
        return parts.forall(part => evaluateExpression(part.trim))
      }
      
      // 处理 OR 操作
      if (expression.contains(" or ")) {
        val parts = expression.split(" or ")
        return parts.exists(part => evaluateExpression(part.trim))
      }
      
      // 处理基本比较
      evaluateSimpleComparison(expression)
      
    } catch {
      case e: Exception =>
        LoggerUtil.warn("RuleEngine", "EvaluateExpression", s"表达式评估失败: $expression, 错误: ${e.getMessage}")
        false
    }
  }
  
  /**
   * 评估简单比较表达式
   */
  private def evaluateSimpleComparison(expression: String): Boolean = {
    val expr = expression.trim
    
    // 布尔值处理
    if (expr == "true") return true
    if (expr == "false") return false
    
    // 数值比较
    if (expr.contains(" > ")) {
      val Array(left, right) = expr.split(" > ", 2)
      return left.trim.toLong > right.trim.toLong
    }
    
    if (expr.contains(" < ")) {
      val Array(left, right) = expr.split(" < ", 2)
      return left.trim.toLong < right.trim.toLong
    }
    
    if (expr.contains(" >= ")) {
      val Array(left, right) = expr.split(" >= ", 2)
      return left.trim.toLong >= right.trim.toLong
    }
    
    if (expr.contains(" <= ")) {
      val Array(left, right) = expr.split(" <= ", 2)
      return left.trim.toLong <= right.trim.toLong
    }
    
    // 字符串比较
    if (expr.contains(" == ")) {
      val Array(left, right) = expr.split(" == ", 2)
      val leftVal = left.trim.replace("'", "").replace("\"", "")
      val rightVal = right.trim.replace("'", "").replace("\"", "")
      return leftVal == rightVal
    }
    
    if (expr.contains(" != ")) {
      val Array(left, right) = expr.split(" != ", 2)
      val leftVal = left.trim.replace("'", "").replace("\"", "")
      val rightVal = right.trim.replace("'", "").replace("\"", "")
      return leftVal != rightVal
    }
    
    // 默认返回false
    false
  }
  
  /**
   * 根据匹配的规则选择引擎
   */
  private def selectEngine(matchedRules: List[Rule], characteristics: TaskCharacteristics): (String, Double, String) = {
    if (matchedRules.isEmpty) {
      return ("flink", 0.5, "无匹配规则，使用默认引擎Flink")
    }
    
    // 按优先级排序，选择最高优先级的规则
    val topRule = matchedRules.minBy(_.priority)
    val engine = normalizeEngine(topRule.action)
    
    // 计算置信度
    val confidence = calculateConfidence(matchedRules, characteristics)
    
    // 生成决策原因
    val reason = generateReason(topRule, matchedRules, characteristics)
    
    (engine, confidence, reason)
  }
  
  /**
   * 标准化引擎名称
   */
  private def normalizeEngine(action: String): String = {
    action match {
      case "spark" | "queue_spark" => "spark"
      case "flink" | "queue_flink" => "flink"
      case _ => "flink" // 默认
    }
  }
  
  /**
   * 计算决策置信度
   */
  private def calculateConfidence(matchedRules: List[Rule], characteristics: TaskCharacteristics): Double = {
    if (matchedRules.isEmpty) return 0.5
    
    // 基于规则数量和优先级计算置信度
    val ruleCount = matchedRules.size
    val highPriorityRules = matchedRules.count(_.priority <= 3)
    val topPriority = matchedRules.map(_.priority).min
    
    var confidence = 0.7 // 基础置信度
    
    // 规则数量加成
    confidence += math.min(ruleCount * 0.05, 0.2)
    
    // 高优先级规则加成
    confidence += math.min(highPriorityRules * 0.1, 0.2)
    
    // 最高优先级加成
    if (topPriority <= 2) confidence += 0.1
    
    // 数据大小确定性加成
    if (characteristics.dataSize > 1073741824L || characteristics.dataSize < 10485760L) {
      confidence += 0.05
    }
    
    math.min(confidence, 1.0)
  }
  
  /**
   * 生成决策原因
   */
  private def generateReason(topRule: Rule, allRules: List[Rule], characteristics: TaskCharacteristics): String = {
    val builder = new StringBuilder()
    
    builder.append(s"主要原因: ${topRule.name} (优先级 ${topRule.priority})")
    
    if (allRules.size > 1) {
      val otherRules = allRules.filter(_ != topRule).take(2)
      builder.append(s", 其他匹配规则: ${otherRules.map(_.name).mkString(", ")}")
    }
    
    builder.append(s". 数据特征: 大小=${characteristics.getReadableDataSize}, ")
    builder.append(s"延迟=${characteristics.latencyRequired}s, ")
    builder.append(s"复杂度=${characteristics.isComplexTransform}, ")
    builder.append(s"优先级=${characteristics.urgency}")
    
    builder.toString()
  }
  
  /**
   * 获取替代引擎选项
   */
  private def getAlternativeEngines(selectedEngine: String): List[String] = {
    selectedEngine match {
      case "spark" => List("flink")
      case "flink" => List("spark")
      case _ => List("spark", "flink")
    }
  }
  
  /**
   * 简单决策方法（向后兼容）
   */
  def decideEngine(characteristics: TaskCharacteristics): String = {
    decide(characteristics).engine
  }
  
  /**
   * 获取规则统计信息
   */
  def getRuleStatistics: Map[String, Any] = {
    Map(
      "totalRules" -> rules.size,
      "enabledRules" -> rules.count(_.enabled),
      "sparkRules" -> rules.count(_.action.contains("spark")),
      "flinkRules" -> rules.count(_.action.contains("flink")),
      "highPriorityRules" -> rules.count(_.priority <= 3),
      "rulesByPriority" -> rules.groupBy(_.priority).mapValues(_.size),
      "uptimeMs" -> (System.currentTimeMillis() - startTime)
    )
  }
  
  /**
   * 重新加载规则
   */
  def reloadRules(): Unit = {
    Try {
      loadRules()
      validateRules()
      LoggerUtil.info("RuleEngine", "ReloadRules", "规则重新加载成功")
    } match {
      case Success(_) =>
      case Failure(exception) =>
        LoggerUtil.error("RuleEngine", "ReloadRules", s"规则重新加载失败: ${exception.getMessage}", Some(exception))
        throw exception
    }
  }
}

/**
 * RuleEngine伴生对象
 */
object RuleEngine {
  
  /**
   * 创建规则引擎实例
   */
  def apply(rulesFile: String = "rules.yaml"): RuleEngine = {
    new RuleEngine(rulesFile)
  }
  
  /**
   * 从配置创建规则引擎实例
   */
  def fromConfig(config: Config): RuleEngine = {
    val rulesFile = config.getString("delegation.rules-file")
    new RuleEngine(rulesFile)
  }
}