package com.framework.delegation

import com.typesafe.config.ConfigFactory
import com.typesafe.scalalogging.LazyLogging
import scala.util.{Try, Success, Failure}

/**
 * 任务委派层示例应用
 * 演示如何使用RuleEngine和WorkloadClassifier进行智能任务分配
 */
object TaskDelegationExample extends App with LazyLogging {
  
  // 加载配置
  val config = ConfigFactory.load()
  
      // logger.info("=== 混合数据处理框架 - 任务委派层演示 ===")
  
  // 演示规则引擎
  demonstrateRuleEngine()
  
  // 演示工作负载分类器
  demonstrateWorkloadClassifier()
  
  // 演示完整的任务委派流程
  demonstrateCompleteWorkflow()
  
  /**
   * 演示规则引擎功能
   */
  def demonstrateRuleEngine(): Unit = {
      // logger.info("--- 规则引擎演示 ---")
    
    Try {
      // 创建规则引擎实例
      val ruleEngine = new RuleEngine("rules.yaml")
      
      // 测试用例1: 大文件处理
      val largeFileTask = TaskCharacteristics(
        dataSize = 2L * 1024 * 1024 * 1024, // 2GB
        latencyRequired = 600,                // 10分钟
        isComplexTransform = false,
        urgency = "medium"
      )
      
      val result1 = ruleEngine.decide(largeFileTask)
      // logger.info(s"大文件任务决策: ${result1.getSummary}")
      
      // 测试用例2: 低延迟任务
      val lowLatencyTask = TaskCharacteristics(
        dataSize = 50L * 1024 * 1024,       // 50MB
        latencyRequired = 15,                 // 15秒
        isComplexTransform = false,
        urgency = "high"
      )
      
      val result2 = ruleEngine.decide(lowLatencyTask)
      // logger.info(s"低延迟任务决策: ${result2.getSummary}")
      
      // 测试用例3: 复杂转换任务
      val complexTask = TaskCharacteristics(
        dataSize = 500L * 1024 * 1024,      // 500MB
        latencyRequired = 300,                // 5分钟
        isComplexTransform = true,
        urgency = "medium"
      )
      
      val result3 = ruleEngine.decide(complexTask)
      // logger.info(s"复杂转换任务决策: ${result3.getSummary}")
      
      // 测试用例4: Spark集群繁忙场景
      val busyClusterTask = TaskCharacteristics(
        dataSize = 200L * 1024 * 1024,      // 200MB
        latencyRequired = 1200,               // 20分钟
        isComplexTransform = false,
        urgency = "low",
        sparkClusterBusy = true
      )
      
      val result4 = ruleEngine.decide(busyClusterTask)
      // logger.info(s"集群繁忙任务决策: ${result4.getSummary}")
      
      // 显示规则统计信息
      val stats = ruleEngine.getRuleStatistics
      // logger.info(s"规则引擎统计: $stats")
      
    } match {
      case Success(_) => logger.info("规则引擎演示完成")
      case Failure(exception) => logger.error("规则引擎演示失败", exception)
    }
  }
  
  /**
   * 演示工作负载分类器功能
   */
  def demonstrateWorkloadClassifier(): Unit = {
      // logger.info("--- 工作负载分类器演示 ---")
    
    Try {
      // 创建工作负载分类器实例
      val classifier = WorkloadClassifier.fromConfig(config)
      
      // 测试用例1: 本地大文件
      val localLargeFile = "/tmp/large_dataset.csv"
      val characteristics1 = classifier.classify(
        inputPath = localLargeFile,
        sqlQuery = Some("SELECT * FROM users WHERE age > 25 GROUP BY city"),
        latencyHint = Some(300),
        urgencyHint = Some("medium")
      )
      // logger.info(s"本地大文件分类: $characteristics1")
      
      // 测试用例2: HDFS流数据
      val hdfsStreamPath = "hdfs://localhost:9000/stream/kafka-data"
      val characteristics2 = classifier.classify(
        inputPath = hdfsStreamPath,
        sqlQuery = Some("SELECT COUNT(*) FROM events WHERE timestamp > now() - INTERVAL '1 hour'"),
        latencyHint = Some(30),
        urgencyHint = Some("high")
      )
      // logger.info(s"HDFS流数据分类: $characteristics2")
      
      // 测试用例3: 复杂SQL查询
      val complexSqlPath = "/data/analytics/user_behavior.parquet"
      val complexSql = """
        SELECT 
          u.id, u.name, 
          COUNT(DISTINCT o.id) as order_count,
          SUM(o.amount) as total_amount,
          RANK() OVER (PARTITION BY u.city ORDER BY SUM(o.amount) DESC) as city_rank
        FROM users u
        LEFT JOIN orders o ON u.id = o.user_id
        WHERE o.created_date >= '2023-01-01'
        GROUP BY u.id, u.name, u.city
        HAVING COUNT(o.id) > 5
        ORDER BY total_amount DESC
      """
      
      val characteristics3 = classifier.classify(
        inputPath = complexSqlPath,
        sqlQuery = Some(complexSql),
        latencyHint = Some(1800),
        urgencyHint = Some("low")
      )
      // logger.info(s"复杂SQL查询分类: $characteristics3")
      
      // 显示分类器统计信息
      val stats = classifier.getClassificationStatistics
      // logger.info(s"分类器统计: $stats")
      
      // 关闭分类器
      classifier.close()
      
    } match {
      case Success(_) => logger.info("工作负载分类器演示完成")
      case Failure(exception) => logger.error("工作负载分类器演示失败", exception)
    }
  }
  
  /**
   * 演示完整的任务委派工作流程
   */
  def demonstrateCompleteWorkflow(): Unit = {
      // logger.info("--- 完整任务委派工作流程演示 ---")
    
    Try {
      // 创建组件实例
      val classifier = WorkloadClassifier.fromConfig(config)
      val ruleEngine = new RuleEngine("rules.yaml")
      
      // 模拟不同类型的任务
      val tasks = List(
        ("实时用户行为分析", "/stream/user-events", Some("SELECT user_id, COUNT(*) FROM events GROUP BY user_id"), Some(10), Some("high")),
        ("每日销售报表", "/batch/sales-data.csv", Some("SELECT DATE(created_at), SUM(amount) FROM sales GROUP BY DATE(created_at)"), Some(3600), Some("medium")),
        ("机器学习模型训练", "/ml/training-data.parquet", Some("SELECT * FROM features WHERE label IS NOT NULL"), Some(7200), Some("low")),
        ("数据质量检查", "/quality/raw-data", None, Some(300), Some("medium")),
        ("A/B测试分析", "/experiments/ab-test.json", Some("SELECT variant, AVG(conversion_rate) FROM experiments GROUP BY variant"), Some(600), Some("high"))
      )
      
      // logger.info(s"开始处理 ${tasks.size} 个任务")
      
      tasks.zipWithIndex.foreach { case ((taskName, inputPath, sqlQuery, latencyHint, urgencyHint), index) =>
      // logger.info(s"\n>>> 处理任务 ${index + 1}: $taskName")
        
        Try {
          // 步骤1: 工作负载分类
          val startTime = System.currentTimeMillis()
          val characteristics = classifier.classify(inputPath, sqlQuery, latencyHint, urgencyHint)
          val classificationTime = System.currentTimeMillis() - startTime
          
      // logger.info(s"分类完成 (${classificationTime}ms): 数据大小=${characteristics.getReadableDataSize}, " +
      //              s"延迟=${characteristics.latencyRequired}s, 复杂度=${characteristics.isComplexTransform}, " +
      //              s"紧急度=${characteristics.urgency}")
          
          // 步骤2: 规则决策
          val decisionStartTime = System.currentTimeMillis()
          val decision = ruleEngine.decide(characteristics)
          val decisionTime = System.currentTimeMillis() - decisionStartTime
          
      // logger.info(s"决策完成 (${decisionTime}ms): ${decision.getSummary}")
      // logger.info(s"决策理由: ${decision.reason}")
          
          // 步骤3: 模拟任务执行
          executeTask(taskName, decision.engine, characteristics)
          
          val totalTime = System.currentTimeMillis() - startTime
      // logger.info(s"任务 '$taskName' 处理完成，总耗时: ${totalTime}ms")
          
        } match {
          case Success(_) =>
          case Failure(exception) =>
      // logger.error(s"任务 '$taskName' 处理失败: ${exception.getMessage}", exception)
        }
      }
      
      // 清理资源
      classifier.close()
      
      // logger.info("\n=== 工作流程演示完成 ===")
      
      // 显示性能统计
      showPerformanceStatistics(ruleEngine, classifier)
      
    } match {
      case Success(_) => logger.info("完整工作流程演示成功")
      case Failure(exception) => logger.error("完整工作流程演示失败", exception)
    }
  }
  
  /**
   * 模拟任务执行
   */
  private def executeTask(taskName: String, engine: String, characteristics: TaskCharacteristics): Unit = {
      // logger.info(s">>> 在 $engine 引擎上执行任务: $taskName")
    
    // 模拟执行时间（基于数据大小和复杂度）
    val baseTime = characteristics.dataSize match {
      case size if size > 1024 * 1024 * 1024 => 100  // 大文件
      case size if size > 100 * 1024 * 1024 => 50    // 中文件
      case _ => 20                                     // 小文件
    }
    
    val complexityMultiplier = if (characteristics.isComplexTransform) 2.0 else 1.0
    val executionTime = (baseTime * complexityMultiplier).toInt
    
    try {
      Thread.sleep(executionTime) // 模拟执行时间
      // logger.info(s"✓ 任务执行成功，耗时: ${executionTime}ms")
    } catch {
      case _: InterruptedException =>
      // logger.warn("任务执行被中断")
    }
  }
  
  /**
   * 显示性能统计信息
   */
  private def showPerformanceStatistics(ruleEngine: RuleEngine, classifier: WorkloadClassifier): Unit = {
      // logger.info("--- 性能统计信息 ---")
    
    val ruleStats = ruleEngine.getRuleStatistics
    val classifierStats = classifier.getClassificationStatistics
    
      // logger.info("规则引擎统计:")
    ruleStats.foreach { case (key, value) =>
      // logger.info(s"  $key: $value")
    }
    
      // logger.info("分类器统计:")
    classifierStats.foreach { case (key, value) =>
      // logger.info(s"  $key: $value")
    }
  }
}