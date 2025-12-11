package com.framework.processing

import com.typesafe.scalalogging.LazyLogging
import scopt.OptionParser
import scala.util.{Try, Success, Failure}

/**
 * Spark处理器应用程序
 * 可以作为独立的Spark应用程序运行
 */
object SparkProcessorApp extends App with LazyLogging {
  
  // 命令行参数配置
  case class CommandLineConfig(
    input: String = "",
    format: String = "json",
    output: Option[String] = None,
    master: String = "local[*]",
    sql: Option[String] = None
  )
  
  // 解析命令行参数
  val parser = new OptionParser[CommandLineConfig]("SparkProcessorApp") {
    head("SparkProcessorApp", "1.0")
    
    opt[String]('i', "input")
      .required()
      .action((x, c) => c.copy(input = x))
      .text("输入数据路径")
    
    opt[String]('f', "format")
      .action((x, c) => c.copy(format = x))
      .text("数据格式 (json, csv, parquet)")
    
    opt[String]('o', "output")
      .action((x, c) => c.copy(output = Some(x)))
      .text("输出路径")
    
    opt[String]('m', "master")
      .action((x, c) => c.copy(master = x))
      .text("Spark master地址")
    
    opt[String]('s', "sql")
      .action((x, c) => c.copy(sql = Some(x)))
      .text("要执行的SQL查询")
  }
  
  parser.parse(args, CommandLineConfig()) match {
    case Some(config) =>
      runSparkProcessor(config)
    case None =>
      // logger.error("参数解析失败")
      System.exit(1)
  }
  
  /**
   * 运行Spark处理器
   */
  def runSparkProcessor(config: CommandLineConfig): Unit = {
      // logger.info("启动Spark处理器应用程序")
      // logger.info(s"配置: $config")
    
    val processor = new SparkProcessor(
      master = config.master,
      appName = s"SparkProcessorApp-${System.currentTimeMillis()}"
    )
    
    try {
      // 处理批数据
      val result = processor.processBatch(
        inputPath = config.input,
        format = config.format,
        outputPath = config.output
      )
      
      // logger.info(s"批处理结果: ${result.getSummary}")
      
      // 如果有SQL查询，执行它
      config.sql.foreach { sql =>
      // logger.info(s"执行SQL查询: $sql")
        
        Try {
          // 首先读取数据并创建临时视图
          val df = processor.spark.read
            .format(config.format)
            .option("header", "true")
            .option("inferSchema", "true")
            .load(config.input)
          
          processor.createTempView(df, "input_data")
          
          // 执行SQL查询
          val sqlResult = processor.executeSQL(sql)
          
      // logger.info("SQL查询结果:")
          sqlResult.show(20, truncate = false)
          
          // 如果有输出路径，保存SQL结果
          config.output.foreach { outputPath =>
            sqlResult.coalesce(1)
              .write
              .mode("overwrite")
              .option("header", "true")
              .csv(s"$outputPath/sql_result")
            
      // logger.info(s"SQL查询结果已保存到: $outputPath/sql_result")
          }
          
        } match {
          case Success(_) =>
      // logger.info("SQL查询执行成功")
          case Failure(exception) =>
      // logger.error(s"SQL查询执行失败: ${exception.getMessage}", exception)
        }
      }
      
      // 显示应用程序信息
      val appInfo = processor.getApplicationInfo
      // logger.info(s"应用程序信息: $appInfo")
      
      val clusterInfo = processor.getClusterInfo
      // logger.info(s"集群信息: $clusterInfo")
      
      if (result.success) {
      // logger.info("Spark处理器应用程序执行成功")
        System.exit(0)
      } else {
      // logger.error("Spark处理器应用程序执行失败")
        System.exit(1)
      }
      
    } catch {
      case e: Exception =>
      // logger.error(s"应用程序执行异常: ${e.getMessage}", e)
        System.exit(1)
    } finally {
      processor.stop()
    }
  }
}