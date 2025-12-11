package com.framework.processing

import com.typesafe.config.ConfigFactory
import com.typesafe.scalalogging.LazyLogging
import scala.util.{Try, Success, Failure}
import scala.concurrent.{ExecutionContext, Await}
import scala.concurrent.duration._
import java.io.{File, PrintWriter}
import java.nio.file.{Files, Paths}

/**
 * Spark处理器示例应用
 * 演示如何使用SparkProcessor和SparkJobSubmitter
 */
object SparkProcessorExample extends App with LazyLogging {
  
  implicit val ec: ExecutionContext = ExecutionContext.global
  
  // 加载配置
  val config = ConfigFactory.load()
  
      // logger.info("=== 混合数据处理框架 - Spark处理器演示 ===")
  
  // 演示Spark处理器
  demonstrateSparkProcessor()
  
  // 演示作业提交器
  demonstrateJobSubmitter()
  
  /**
   * 演示Spark处理器直接使用
   */
  def demonstrateSparkProcessor(): Unit = {
      // logger.info("--- Spark处理器直接使用演示 ---")
    
    var processor: SparkProcessor = null
    
    try {
      // 创建测试数据
      val testDataPath = createTestData()
      
      // 创建Spark处理器
      processor = SparkProcessor.local("2")
      
      // logger.info(s"Spark应用信息: ${processor.getApplicationInfo}")
      // logger.info(s"集群信息: ${processor.getClusterInfo}")
      
      // 测试用例1: 处理JSON数据
      // logger.info(">>> 处理JSON数据")
      val jsonResult = processor.processBatch(
        inputPath = s"$testDataPath/users.json",
        format = "json",
        outputPath = Some(s"$testDataPath/output/json_result")
      )
      
      // logger.info(s"JSON处理结果: ${jsonResult.getSummary}")
      // logger.info(s"处理速度: ${jsonResult.getProcessingRate} 记录/秒")
      
      // 测试用例2: 处理CSV数据
      // logger.info(">>> 处理CSV数据")
      val csvResult = processor.processBatch(
        inputPath = s"$testDataPath/sales.csv",
        format = "csv",
        outputPath = Some(s"$testDataPath/output/csv_result")
      )
      
      // logger.info(s"CSV处理结果: ${csvResult.getSummary}")
      
      // 测试用例3: 执行SQL查询
      // logger.info(">>> 执行SQL查询")
      
      // 读取数据并创建临时视图
      val salesDf = processor.spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(s"$testDataPath/sales.csv")
      
      processor.createTempView(salesDf, "sales")
      
      // 执行复杂SQL查询
      val sqlQuery = """
        SELECT 
          product_category,
          COUNT(*) as total_orders,
          SUM(amount) as total_revenue,
          AVG(amount) as avg_order_value,
          MAX(amount) as max_order,
          MIN(amount) as min_order
        FROM sales 
        WHERE amount > 100
        GROUP BY product_category
        ORDER BY total_revenue DESC
      """
      
      val sqlResult = processor.executeSQL(sqlQuery)
      // logger.info("SQL查询结果:")
      sqlResult.show(10, truncate = false)
      
      // 测试用例4: 数据质量分析
      // logger.info(">>> 数据质量分析")
      analyzeDataQuality(processor, s"$testDataPath/users.json", "json")
      
      // logger.info("Spark处理器演示完成")
      
    } catch {
      case exception: Exception => 
      // logger.error("Spark处理器演示失败", exception)
    } finally {
      if (processor != null) {
        processor.stop()
      }
    }
  }
  
  /**
   * 演示作业提交器
   */
  def demonstrateJobSubmitter(): Unit = {
      // logger.info("--- Spark作业提交器演示 ---")
    
    Try {
      val testDataPath = createTestData()
      val submitter = new SparkJobSubmitter(config)
      
      // 提交数据处理作业
      // logger.info(">>> 提交批处理作业")
      
      val jobFuture = submitter.submitDataProcessingJob(
        inputPath = s"$testDataPath/users.json",
        format = "json",
        outputPath = Some(s"$testDataPath/output/job_result"),
        master = "local[2]"
      )
      
      // 等待作业完成
      // logger.info("等待作业完成...")
      val jobResult = Await.result(jobFuture, 60.seconds)
      
      // logger.info(s"作业执行结果: ${jobResult.getSummary}")
      
      // 显示活跃作业状态
      val activeJobs = submitter.getActiveJobs
      // logger.info(s"活跃作业: $activeJobs")
      
      // 关闭提交器
      submitter.shutdown()
      
    } match {
      case Success(_) => logger.info("作业提交器演示完成")
      case Failure(exception) => logger.error("作业提交器演示失败", exception)
    }
  }
  
  /**
   * 数据质量分析
   */
  def analyzeDataQuality(processor: SparkProcessor, inputPath: String, format: String): Unit = {
      // logger.info("执行数据质量分析")
    
    Try {
      val df = processor.spark.read
        .format(format)
        .option("multiline", "true")
        .option("inferSchema", "true")
        .load(inputPath)
      
      processor.createTempView(df, "quality_check")
      
      // 数据完整性检查
      val completenessQuery = """
        SELECT 
          COUNT(*) as total_records,
          COUNT(DISTINCT id) as unique_ids,
          SUM(CASE WHEN name IS NULL OR name = '' THEN 1 ELSE 0 END) as missing_names,
          SUM(CASE WHEN age IS NULL THEN 1 ELSE 0 END) as missing_ages,
          SUM(CASE WHEN email IS NULL OR email = '' THEN 1 ELSE 0 END) as missing_emails
        FROM quality_check
      """
      
      val completenessResult = processor.executeSQL(completenessQuery)
      // logger.info("数据完整性检查:")
      completenessResult.show(truncate = false)
      
      // 数据一致性检查
      val consistencyQuery = """
        SELECT 
          'Age Range' as check_type,
          COUNT(*) as violations
        FROM quality_check 
        WHERE age < 0 OR age > 120
        
        UNION ALL
        
        SELECT 
          'Email Format' as check_type,
          COUNT(*) as violations
        FROM quality_check 
        WHERE email IS NOT NULL AND email NOT RLIKE '^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$'
      """
      
      val consistencyResult = processor.executeSQL(consistencyQuery)
      // logger.info("数据一致性检查:")
      consistencyResult.show(truncate = false)
      
    } match {
      case Success(_) => logger.info("数据质量分析完成")
      case Failure(exception) => logger.error("数据质量分析失败", exception)
    }
  }
  
  /**
   * 创建测试数据
   */
  def createTestData(): String = {
    val testDir = "./test_data"
    val testDirPath = Paths.get(testDir)
    
    if (!Files.exists(testDirPath)) {
      Files.createDirectories(testDirPath)
    }
    
    // 创建用户JSON数据
    val usersJson = """[
      {"id": 1, "name": "张三", "age": 25, "email": "zhangsan@example.com", "city": "北京", "salary": 50000},
      {"id": 2, "name": "李四", "age": 30, "email": "lisi@example.com", "city": "上海", "salary": 60000},
      {"id": 3, "name": "王五", "age": 28, "email": "wangwu@example.com", "city": "深圳", "salary": 55000},
      {"id": 4, "name": "赵六", "age": 35, "email": "zhaoliu@example.com", "city": "广州", "salary": 65000},
      {"id": 5, "name": "孙七", "age": 22, "email": "sunqi@example.com", "city": "杭州", "salary": 45000},
      {"id": 6, "name": "周八", "age": 40, "email": "zhouba@example.com", "city": "成都", "salary": 70000},
      {"id": 7, "name": "吴九", "age": 33, "email": "wujiu@example.com", "city": "西安", "salary": 58000},
      {"id": 8, "name": "郑十", "age": 27, "email": "zhengshi@example.com", "city": "南京", "salary": 52000},
      {"id": 9, "name": "钱十一", "age": 29, "email": "qianshiyi@example.com", "city": "武汉", "salary": 56000},
      {"id": 10, "name": "孔十二", "age": 31, "email": "kongshier@example.com", "city": "重庆", "salary": 59000}
    ]"""
    
    writeToFile(s"$testDir/users.json", usersJson)
    
    // 创建销售CSV数据
    val salesCsv = """order_id,customer_name,product_category,amount,order_date,city
1,张三,电子产品,1500.50,2023-01-15,北京
2,李四,服装,800.00,2023-01-16,上海
3,王五,家居,1200.75,2023-01-17,深圳
4,赵六,电子产品,2300.00,2023-01-18,广州
5,孙七,书籍,150.25,2023-01-19,杭州
6,周八,电子产品,3200.80,2023-01-20,成都
7,吴九,服装,650.00,2023-01-21,西安
8,郑十,家居,980.50,2023-01-22,南京
9,钱十一,电子产品,1750.00,2023-01-23,武汉
10,孔十二,服装,420.75,2023-01-24,重庆
11,张三,家居,890.00,2023-01-25,北京
12,李四,电子产品,2100.25,2023-01-26,上海
13,王五,书籍,280.50,2023-01-27,深圳
14,赵六,服装,720.00,2023-01-28,广州
15,孙七,电子产品,1950.75,2023-01-29,杭州"""
    
    writeToFile(s"$testDir/sales.csv", salesCsv)
    
      // logger.info(s"测试数据已创建: $testDir")
    testDir
  }
  
  /**
   * 写入文件
   */
  def writeToFile(filePath: String, content: String): Unit = {
    val writer = new PrintWriter(new File(filePath))
    try {
      writer.write(content)
    } finally {
      writer.close()
    }
  }
}