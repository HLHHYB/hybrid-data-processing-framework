package com.framework.processing

import org.apache.spark.sql.{SparkSession, DataFrame, Row}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import com.typesafe.scalalogging.LazyLogging
import com.typesafe.config.{Config, ConfigFactory}
import scala.util.{Try, Success, Failure}

/**
 * Spark批处理处理器
 * 负责处理大规模批数据，支持多种数据格式
 * 
 * @param master Spark主节点地址
 * @param appName 应用程序名称
 * @param config 配置对象
 */
class SparkProcessor(
  master: String = "local[*]", 
  appName: String = "HDPFramework-SparkProcessor",
  config: Config = ConfigFactory.load()
) extends LazyLogging {
  
  // Spark会话
  private var sparkSession: Option[SparkSession] = None
  private val startTime = System.currentTimeMillis()
  
  // 初始化Spark会话
  initialize()
  
  /**
   * 获取Spark会话实例
   */
  def spark: SparkSession = {
    sparkSession.getOrElse {
      throw new IllegalStateException("Spark会话未初始化")
    }
  }
  
  /**
   * 初始化Spark会话
   */
  private def initialize(): Unit = {
    Try {
      // logger.info(s"初始化Spark处理器: master=$master, appName=$appName")
      
      val builder = SparkSession.builder()
        .master(master)
        .appName(appName)
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        
      // 从配置文件加载Spark配置
      loadSparkConfigurations(builder)
      
      val session = builder.getOrCreate()
      sparkSession = Some(session)
      
      // 设置日志级别
      session.sparkContext.setLogLevel("WARN")
      
      // logger.info(s"Spark会话已初始化: ${session.version}")
      // logger.info(s"Spark Master: ${session.sparkContext.master}")
      // logger.info(s"应用程序ID: ${session.sparkContext.applicationId}")
      
    } match {
      case Success(_) =>
      // logger.info("Spark处理器初始化成功")
      case Failure(exception) =>
      // logger.error(s"Spark处理器初始化失败: ${exception.getMessage}", exception)
        throw new RuntimeException("Spark处理器初始化失败", exception)
    }
  }
  
  /**
   * 从配置文件加载Spark配置
   */
  private def loadSparkConfigurations(builder: SparkSession.Builder): Unit = {
    try {
      if (config.hasPath("spark")) {
        val sparkConfig = config.getConfig("spark")
        
        // 加载核心配置
        if (sparkConfig.hasPath("executor.memory")) {
          builder.config("spark.executor.memory", sparkConfig.getString("executor.memory"))
        }
        
        if (sparkConfig.hasPath("executor.cores")) {
          builder.config("spark.executor.cores", sparkConfig.getInt("executor.cores").toString)
        }
        
        if (sparkConfig.hasPath("driver.memory")) {
          builder.config("spark.driver.memory", sparkConfig.getString("driver.memory"))
        }
        
        if (sparkConfig.hasPath("sql.warehouse.dir")) {
          builder.config("spark.sql.warehouse.dir", sparkConfig.getString("sql.warehouse.dir"))
        }
        
      // logger.info("已加载Spark配置")
      }
    } catch {
      case e: Exception =>
      // logger.warn(s"加载Spark配置时发生错误: ${e.getMessage}")
    }
  }
  
  /**
   * 处理批数据
   * 
   * @param inputPath 输入数据路径
   * @param format 数据格式（json, csv, parquet等）
   * @param outputPath 输出路径（可选）
   * @return 处理结果统计
   */
  def processBatch(
    inputPath: String, 
    format: String, 
    outputPath: Option[String] = None
  ): BatchProcessingResult = {
    
    val jobStartTime = System.currentTimeMillis()
      // logger.info(s"开始批处理作业: 输入=$inputPath, 格式=$format")
    
    Try {
      // 1. 读取数据
      val df = readData(inputPath, format)
      // logger.info(s"成功读取数据: ${df.count()} 行, ${df.columns.length} 列")
      
      // 2. 数据预处理和验证
      val cleanedDf = preprocessData(df)
      
      // 3. 执行基本统计分析
      val statistics = performStatisticalAnalysis(cleanedDf)
      
      // 4. 保存结果
      outputPath.foreach { path =>
        saveResults(cleanedDf, statistics, path)
      }
      
      val executionTime = System.currentTimeMillis() - jobStartTime
      
      BatchProcessingResult(
        success = true,
        recordCount = cleanedDf.count(),
        columnCount = cleanedDf.columns.length,
        executionTimeMs = executionTime,
        statistics = statistics,
        errorMessage = None
      )
      
    } match {
      case Success(result) =>
      // logger.info(s"批处理作业完成: ${result.recordCount} 条记录, 耗时 ${result.executionTimeMs}ms")
        result
      case Failure(exception) =>
        val executionTime = System.currentTimeMillis() - jobStartTime
      // logger.error(s"批处理作业失败: ${exception.getMessage}", exception)
        
        BatchProcessingResult(
          success = false,
          recordCount = 0,
          columnCount = 0,
          executionTimeMs = executionTime,
          statistics = Map.empty,
          errorMessage = Some(exception.getMessage)
        )
    }
  }
  
  /**
   * 读取数据
   */
  private def readData(inputPath: String, format: String): DataFrame = {
      // logger.debug(s"读取数据: 路径=$inputPath, 格式=$format")
    
    val normalizedFormat = format.toLowerCase.trim
    
    // 检查路径是否为目录，如果是，找到目录下的数据文件
    val actualPath = {
      val file = new java.io.File(inputPath)
      if (file.isDirectory) {
        // 根据格式找到对应的文件
        val files = file.listFiles()
        if (files != null && files.nonEmpty) {
          normalizedFormat match {
            case "csv" =>
              val csvFiles = files.filter(_.getName.endsWith(".csv"))
              if (csvFiles.nonEmpty) csvFiles.head.getAbsolutePath else inputPath
            case "json" =>
              val jsonFiles = files.filter(_.getName.endsWith(".json"))
              if (jsonFiles.nonEmpty) jsonFiles.head.getAbsolutePath else inputPath
            case "text" | "txt" =>
              val textFiles = files.filter(f => f.getName.endsWith(".txt") || f.getName.endsWith(".log"))
              if (textFiles.nonEmpty) textFiles.head.getAbsolutePath else inputPath
            case _ =>
              inputPath // 使用原路径，Spark会自动处理目录
          }
        } else inputPath
      } else inputPath
    }
    
    normalizedFormat match {
      case "json" =>
        spark.read
          .option("multiline", "true")
          .option("inferSchema", "true")
          .json(actualPath)
          
      case "csv" =>
        spark.read
          .option("header", "true")
          .option("inferSchema", "true")
          .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
          .csv(actualPath)
          
      case "parquet" =>
        spark.read.parquet(actualPath)
        
      case "orc" =>
        spark.read.orc(actualPath)
        
      case "text" | "txt" =>
        spark.read.text(actualPath)
        
      case _ =>
      // logger.warn(s"未知格式 '$format', 尝试自动推断")
        // 尝试多种格式
        tryAutoDetectFormat(inputPath)
    }
  }
  
  /**
   * 自动检测数据格式
   */
  private def tryAutoDetectFormat(inputPath: String): DataFrame = {
    val formats = List("parquet", "json", "csv")
    
    formats.foldLeft(Option.empty[DataFrame]) { (result, format) =>
      result.orElse {
        Try {
          format match {
            case "parquet" => spark.read.parquet(inputPath)
            case "json" => spark.read.option("multiline", "true").json(inputPath)
            case "csv" => spark.read.option("header", "true").option("inferSchema", "true").csv(inputPath)
          }
        }.toOption
      }
    }.getOrElse {
      throw new IllegalArgumentException(s"无法识别数据格式: $inputPath")
    }
  }
  
  /**
   * 数据预处理
   */
  private def preprocessData(df: DataFrame): DataFrame = {
      // logger.debug("执行数据预处理")
    
    var processedDf = df
    
    // 1. 移除完全空的行
    processedDf = processedDf.na.drop("all")
    
    // 2. 添加处理时间戳
    processedDf = processedDf.withColumn("processing_timestamp", current_timestamp())
    
    // 3. 添加行号
    processedDf = processedDf.withColumn("row_number", monotonically_increasing_id())
    
    // 4. 数据类型优化
    processedDf = optimizeDataTypes(processedDf)
    
      // logger.debug(s"预处理完成: ${processedDf.count()} 行保留")
    processedDf
  }
  
  /**
   * 优化数据类型
   */
  private def optimizeDataTypes(df: DataFrame): DataFrame = {
    var optimizedDf = df
    
    // 为字符串列计算最优长度，为数值列选择合适的类型
    df.dtypes.foreach { case (colName, dataType) =>
      dataType match {
        case "StringType" =>
          // 检查字符串列是否可以转换为数值类型
          val sample = df.select(col(colName)).limit(1000).collect()
          if (sample.nonEmpty && sample.forall(row => 
            row.get(0) != null && row.getString(0).matches("\\d+(\\.\\d+)?"))) {
            Try {
              optimizedDf = optimizedDf.withColumn(colName, col(colName).cast(DoubleType))
            }.recover { case _ => optimizedDf }
          }
        case _ => // 保持其他类型不变
      }
    }
    
    optimizedDf
  }
  
  /**
   * 执行统计分析
   */
  private def performStatisticalAnalysis(df: DataFrame): Map[String, Any] = {
      // logger.debug("执行统计分析")
    
    val startTime = System.currentTimeMillis()
    val statistics = scala.collection.mutable.Map[String, Any]()
    
    try {
      // 基本统计
      statistics("total_rows") = df.count()
      statistics("total_columns") = df.columns.length
      statistics("column_names") = df.columns.toSeq
      
      // 数据类型分布
      val typeDistribution = df.dtypes.groupBy(_._2).mapValues(_.length)
      statistics("data_types") = typeDistribution
      
      // 空值统计
      val nullCounts = df.columns.map { colName =>
        colName -> df.filter(col(colName).isNull || col(colName) === "").count()
      }.toMap
      statistics("null_counts") = nullCounts
      
      // 数值列统计
      val numericColumns = df.dtypes.filter { case (_, dataType) =>
        Set("IntegerType", "LongType", "FloatType", "DoubleType", "DecimalType").contains(dataType)
      }.map(_._1)
      
      if (numericColumns.nonEmpty) {
        val numericStats = df.select(numericColumns.map(col): _*).describe()
        statistics("numeric_summary") = numericStats.collect().map(_.toSeq).toSeq
      }
      
      // 字符串列长度统计
      val stringColumns = df.dtypes.filter(_._2 == "StringType").map(_._1)
      if (stringColumns.nonEmpty) {
        val stringStats = stringColumns.map { colName =>
          val lengths = df.select(length(col(colName)).alias("len"))
            .agg(
              min("len").alias("min_length"),
              max("len").alias("max_length"),
              avg("len").alias("avg_length")
            ).collect().head
          
          colName -> Map(
            "min_length" -> lengths.getLong(0),
            "max_length" -> lengths.getLong(1),
            "avg_length" -> lengths.getDouble(2)
          )
        }.toMap
        statistics("string_stats") = stringStats
      }
      
      // 重复行统计
      val uniqueRows = df.distinct().count()
      val totalRows = df.count()
      statistics("duplicate_rows") = totalRows - uniqueRows
      
      val analysisTime = System.currentTimeMillis() - startTime
      statistics("analysis_time_ms") = analysisTime
      
      // logger.info(s"统计分析完成: ${statistics.size} 项指标, 耗时 ${analysisTime}ms")
      
    } catch {
      case e: Exception =>
      // logger.error(s"统计分析失败: ${e.getMessage}", e)
        statistics("error") = e.getMessage
    }
    
    statistics.toMap
  }
  
  /**
   * 保存处理结果
   */
  private def saveResults(
    df: DataFrame, 
    statistics: Map[String, Any], 
    outputPath: String
  ): Unit = {
      // logger.info(s"保存处理结果到: $outputPath")
    
    Try {
      // 保存处理后的数据
      df.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(s"$outputPath/data")
      
      // 保存统计信息  
      import scala.collection.JavaConverters._
      val statsRows = statistics.map { case (k, v) => Row(k, v.toString) }.toSeq.asJava
      val statsSchema = StructType(Array(
        StructField("key", StringType, nullable = false),
        StructField("value", StringType, nullable = false)
      ))
      val statsJson = spark.createDataFrame(statsRows, statsSchema)
      
      statsJson
        .coalesce(1)
        .write
        .mode("overwrite")
        .json(s"$outputPath/statistics")
      
      // logger.info("结果保存完成")
      
    } match {
      case Success(_) =>
      case Failure(exception) =>
      // logger.error(s"保存结果失败: ${exception.getMessage}", exception)
        throw exception
    }
  }
  
  /**
   * 执行自定义SQL查询
   */
  def executeSQL(sql: String, tempViewName: String = "temp_table"): DataFrame = {
      // logger.info(s"执行SQL查询: $sql")
    
    Try {
      spark.sql(sql)
    } match {
      case Success(result) =>
      // logger.info("SQL查询执行成功")
        result
      case Failure(exception) =>
      // logger.error(s"SQL查询执行失败: ${exception.getMessage}", exception)
        throw exception
    }
  }
  
  /**
   * 注册临时视图
   */
  def createTempView(df: DataFrame, viewName: String): Unit = {
    df.createOrReplaceTempView(viewName)
      // logger.info(s"创建临时视图: $viewName")
  }
  
  /**
   * 获取Spark应用程序信息
   */
  def getApplicationInfo: Map[String, String] = {
    val sc = spark.sparkContext
    Map(
      "applicationId" -> sc.applicationId,
      "applicationName" -> sc.appName,
      "master" -> sc.master,
      "sparkVersion" -> spark.version,
      "startTime" -> new java.util.Date(startTime).toString,
      "executorMemory" -> sc.getConf.get("spark.executor.memory", "未设置"),
      "executorCores" -> sc.getConf.get("spark.executor.cores", "未设置"),
      "driverMemory" -> sc.getConf.get("spark.driver.memory", "未设置")
    )
  }
  
  /**
   * 获取集群资源信息
   */
  def getClusterInfo: Map[String, Any] = {
    val sc = spark.sparkContext
    Map(
      "totalExecutors" -> "N/A", // getExecutorInfos在某些Spark版本中不可用
      "executorIds" -> Seq.empty[String],
      "totalCores" -> sc.defaultParallelism,
      "defaultParallelism" -> sc.defaultParallelism
    )
  }
  
  /**
   * 停止Spark会话
   */
  def stop(): Unit = {
      // logger.info("停止Spark处理器")
    
    sparkSession.foreach { session =>
      Try {
        session.stop()
      // logger.info("Spark会话已停止")
      } match {
        case Success(_) =>
        case Failure(exception) =>
      // logger.warn(s"停止Spark会话时发生错误: ${exception.getMessage}", exception)
      }
    }
    
    sparkSession = None
  }
  
  /**
   * 检查Spark会话是否活跃
   */
  def isActive: Boolean = {
    sparkSession.exists(session => !session.sparkContext.isStopped)
  }
  
  /**
   * 获取SparkSession实例（用于包装器访问）
   */
  def getSparkSession: Option[SparkSession] = {
    sparkSession
  }
  /** 用于包装器访问的SparkSession获取方法 */
}

/**
 * 批处理结果数据类
 */
case class BatchProcessingResult(
  success: Boolean,
  recordCount: Long,
  columnCount: Int,
  executionTimeMs: Long,
  statistics: Map[String, Any],
  errorMessage: Option[String] = None
) {
  
  /**
   * 获取处理结果摘要
   */
  def getSummary: String = {
    if (success) {
      s"成功处理 $recordCount 条记录, $columnCount 列, 耗时 ${executionTimeMs}ms"
    } else {
      s"处理失败: ${errorMessage.getOrElse("未知错误")}, 耗时 ${executionTimeMs}ms"
    }
  }
  
  /**
   * 获取处理速度（记录/秒）
   */
  def getProcessingRate: Double = {
    if (executionTimeMs > 0) recordCount.toDouble / (executionTimeMs / 1000.0)
    else 0.0
  }
  /** 用于包装器访问的SparkSession获取方法 */
}

/**
 * SparkProcessor伴生对象
 */
object SparkProcessor extends LazyLogging {
  
  /**
   * 从配置创建SparkProcessor实例
   */
  def fromConfig(config: Config = ConfigFactory.load()): SparkProcessor = {
    val master = config.getString("spark.master")
    val appName = config.getString("spark.app-name")
    
      // logger.info(s"从配置创建SparkProcessor: master=$master, appName=$appName")
    new SparkProcessor(master, appName, config)
  }
  
  /**
   * 创建本地模式的SparkProcessor
   */
  def local(cores: String = "*"): SparkProcessor = {
    new SparkProcessor(s"local[$cores]")
  }
  
  /**
   * 创建集群模式的SparkProcessor
   */
}
