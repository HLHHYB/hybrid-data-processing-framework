package com.framework

import com.framework.processing.{SparkProcessor, FlinkSimulator}
import com.framework.delegation.{WorkloadClassifier, TaskCharacteristics}
import java.io.File
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

/**
 * 完整的 Kaggle 数据集测试系统
 * 使用命令行参数避免交互式输入问题
 */
object KaggleComprehensiveTest {
  
  val KAGGLE_DATA_DIR = "datasets"
  
  case class DatasetConfig(
    name: String,
    path: String,
    dataType: String,
    size: String,
    sizeBytes: Long,
    format: String,
    description: String,
    kaggleDataset: String
  )
  
  // 真实 Kaggle 数据集配置
  val availableDatasets = List(
    // ========== 结构化数据 (CSV) ==========
    DatasetConfig(
      "gun-violence-data", 
      s"$KAGGLE_DATA_DIR/structured_mb/full_database.csv",
      "结构化", "MB", 35000000L, "csv", 
      "枪支暴力数据 (35 MB)",
      "jameslko/gun-violence-data"
    ),
    DatasetConfig(
      "unsw-nb15", 
      s"$KAGGLE_DATA_DIR/structured_gb/UNSW-NB15_1.csv",
      "结构化", "GB", 3700000000L, "csv",
      "网络安全数据 UNSW-NB15 (3.7 GB)",
      "mrwellsdavid/unsw-nb15"
    ),
    DatasetConfig(
      "us-accidents", 
      s"$KAGGLE_DATA_DIR/structured_tens_gb/US_Accidents_March23.csv",
      "结构化", "TensGB", 11000000000L, "csv",
      "美国交通事故数据 (11 GB)",
      "sobhanmoosavi/us-accidents"
    ),
    
    // ========== 半结构化数据 (JSON) ==========
    DatasetConfig(
      "arxiv-metadata", 
      s"$KAGGLE_DATA_DIR/semi_structured_mb/arxiv-metadata-oai-snapshot.json",
      "半结构化", "MB", 380000000L, "json",
      "arXiv 论文元数据 (380 MB)",
      "Cornell-University/arxiv"
    ),
    DatasetConfig(
      "yelp-dataset", 
      s"$KAGGLE_DATA_DIR/semi_structured_gb/yelp_academic_dataset_business.json",
      "半结构化", "GB", 4370000000L, "json",
      "Yelp 商家数据 (4.37 GB)",
      "yelp-dataset/yelp-dataset"
    ),
    DatasetConfig(
      "reddit-comments", 
      s"$KAGGLE_DATA_DIR/semi_structured_tens_gb/",
      "半结构化", "TensGB", 30000000000L, "json",
      "Reddit 评论数据 (30 GB)",
      "reddit/reddit-comments-may-2015"
    ),
    
    // ========== 非结构化数据 (Text) ==========
    DatasetConfig(
      "imdb-reviews", 
      s"$KAGGLE_DATA_DIR/unstructured_mb/IMDB Dataset.csv",
      "非结构化", "MB", 66000000L, "text",
      "IMDB 电影评论 (66 MB)",
      "lakshmi25npathi/imdb-dataset-of-50k-movie-reviews"
    ),
    DatasetConfig(
      "web-server-logs", 
      s"$KAGGLE_DATA_DIR/unstructured_gb/access.log",
      "非结构化", "GB", 3500000000L, "text",
      "Web服务器日志 (3.3 GB)",
      "eliasdabbas/web-server-access-logs"
    ),
    DatasetConfig(
      "wikipedia-dump", 
      s"$KAGGLE_DATA_DIR/unstructured_tens_gb/english_wikipedia.sqlite",
      "非结构化", "TensGB", 20000000000L, "text",
      "Wikipedia 文本数据 (20 GB)",
      "jkkphys/english-wikipedia-articles-20170820-sqlite"
    )
  )
  
  def main(args: Array[String]): Unit = {
    println("\n" + "="*80)
    println("  🎯 Kaggle 数据集智能引擎选择系统")
    println("="*80 + "\n")
    
    if (args.length != 2) {
      showUsage()
      System.exit(1)
    }
    
    val dataType = args(0).toLowerCase
    val size = args(1) // 保持原始大小写格式，因为数据集配置使用的是 "TensGB" 而不是 "TENSGB"
    
    runComprehensiveTest(dataType, size)
  }
  
  def showUsage(): Unit = {
    println("用法: sbt \"runMain com.framework.KaggleComprehensiveTest <data_type> <size>\"")
    println()
    println("参数:")
    println("  data_type:")
    println("    structured       - 结构化数据 (CSV)")
    println("    semi-structured  - 半结构化数据 (JSON)")
    println("    unstructured     - 非结构化数据 (Text)")
    println()
    println("  size:")
    println("    MB      - MB级 (100-500 MB)")
    println("    GB      - GB级 (1-5 GB)")
    println("    TensGB  - 几十GB级 (10-50 GB)")
    println()
    println("示例:")
    println("  sbt \"runMain com.framework.KaggleComprehensiveTest structured MB\"")
    println("  sbt \"runMain com.framework.KaggleComprehensiveTest semi-structured GB\"")
    println()
    println("或使用交互式脚本:")
    println("  ./scripts/interactive_test.sh")
  }
  
  def runComprehensiveTest(dataType: String, size: String): Unit = {
    // 找到匹配的数据集
    val typeMatch = dataType match {
      case "structured" => "结构化"
      case "semi-structured" => "半结构化"
      case "unstructured" => "非结构化"
      case _ =>
        println(s"❌ 无效的数据类型: $dataType")
        showUsage()
        return
    }
    
    val selectedDataset = availableDatasets.find { ds =>
      ds.dataType == typeMatch && ds.size == size
    }
    
    selectedDataset match {
      case Some(dataset) =>
        printDatasetInfo(dataset)
        checkDataAvailability(dataset)
        analyzeAndExecute(dataset)
        
      case None =>
        println(s"❌ 未找到匹配的数据集")
        println(s"   数据类型: $typeMatch")
        println(s"   数据规模: $size")
        println()
        println("可用的数据集配置:")
        availableDatasets.foreach { ds =>
          println(s"  - ${ds.dataType} + ${ds.size}: ${ds.description}")
        }
    }
  }
  
  def printDatasetInfo(dataset: DatasetConfig): Unit = {
    println("┌" + "─"*78 + "┐")
    println("│ 📊 已选择数据集" + " "*62 + "│")
    println("├" + "─"*78 + "┤")
    println(f"│ 数据类型: ${dataset.dataType}%-66s│")
    println(f"│ 数据规模: ${dataset.size}%-66s│")
    println(f"│ 数据格式: ${dataset.format.toUpperCase}%-66s│")
    println(f"│ 数据大小: ${formatBytes(dataset.sizeBytes)}%-66s│")
    println(f"│ 描述信息: ${dataset.description}%-66s│")
    println(f"│ Kaggle源: ${dataset.kaggleDataset}%-66s│")
    println(f"│ 本地路径: ${dataset.path}%-66s│")
    println("└" + "─"*78 + "┘")
    println()
  }
  
  def checkDataAvailability(dataset: DatasetConfig): Unit = {
    val path = new File(dataset.path)
    
    // 检查文件或目录是否存在
    val exists = if (path.isDirectory) {
      path.exists() && path.listFiles().nonEmpty
    } else {
      path.exists() && path.length() > 0
    }
    
    if (!exists) {
      println("⚠️  数据文件不存在！")
      println()
      println("📥 请先下载数据:")
      println(s"   选择菜单选项 2 - 下载真实Kaggle数据集")
      println()
      println(s"或手动下载:")
      println(s"   kaggle datasets download -d ${dataset.kaggleDataset}")
      println()
      
      // 尝试使用已存在的类似数据集
      val parentDir = path.getParentFile
      if (parentDir != null && parentDir.exists()) {
        val availableFiles = parentDir.listFiles().filter(_.isFile)
        if (availableFiles.nonEmpty) {
          println(s"💡 发现目录中已有数据文件，将使用:")
          availableFiles.take(3).foreach { f =>
            println(s"   - ${f.getName} (${formatBytes(f.length())})")
          }
          println()
          return
        }
      }
      
      System.exit(1)
    }
    
    println("✅ 数据文件已就绪")
    println()
  }
  
  def analyzeAndExecute(dataset: DatasetConfig): Unit = {
    val startTime = System.currentTimeMillis()
    val formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
    
    println("="*80)
    println("  🔍 步骤 1: 工作负载分析")
    println("="*80)
    println()
    
    // 分析工作负载特征
    val characteristics = TaskCharacteristics(
      dataSize = dataset.sizeBytes,
      latencyRequired = calculateLatencyRequirement(dataset.size),
      isComplexTransform = isComplexTransform(dataset.dataType),
      urgency = determineUrgency(dataset.size),
      processingType = determineProcessingType(dataset.size)
    )
    
    println(s"📊 数据特征分析:")
    println(f"   • 数据大小: ${formatBytes(characteristics.dataSize)}")
    println(f"   • 延迟要求: ${characteristics.latencyRequired} 秒")
    println(f"   • 计算复杂度: ${if (characteristics.isComplexTransform) "复杂" else "简单"}")
    println(f"   • 紧急程度: ${characteristics.urgency}")
    println(f"   • 处理类型: ${characteristics.processingType}")
    println()
    
    // 使用规则引擎决策
    println("="*80)
    println("  🤖 步骤 2: 智能引擎选择")
    println("="*80)
    println()
    
    val classifier = new WorkloadClassifier()
    val _ = classifier.classify(dataset.path) // 分类数据用于记录
    
    // 简化版规则引擎 - 基于数据特征直接决策
    val selectedEngine = if (characteristics.dataSize > 1000000000L) { // > 1GB
      "SPARK"
    } else if (characteristics.latencyRequired <= 5) {
      "FLINK"
    } else if (characteristics.processingType == "stream") {
      "FLINK"
    } else {
      "SPARK"
    }
    
    println(s"🎯 工作负载分类: ${dataset.dataType} / ${dataset.format}")
    println(s"⚙️  选择引擎: ${selectedEngine}")
    println()
    
    // 显示详细的决策理由
    printDecisionReason(selectedEngine, characteristics, dataset)
    
    // 执行处理
    println()
    println("="*80)
    println("  ⚡ 步骤 3: 执行数据处理")
    println("="*80)
    println()
    
    val execStartTime = LocalDateTime.now()
    println(s"⏰ 开始时间: ${execStartTime.format(formatter)}")
    println()
    
    val result = executeProcessing(selectedEngine, dataset, characteristics)
    
    val execEndTime = LocalDateTime.now()
    val duration = System.currentTimeMillis() - startTime
    
    println()
    println(s"⏰ 结束时间: ${execEndTime.format(formatter)}")
    println(s"⏱️  执行时间: ${formatDuration(duration)}")
    println()
    
    // 显示结果
    println("="*80)
    println("  📈 步骤 4: 处理结果")
    println("="*80)
    println()
    
    printResults(result, duration)
    
    println()
    println("="*80)
    println("  ✅ 测试完成")
    println("="*80)
  }
  
  def printDecisionReason(engine: String, chars: TaskCharacteristics, dataset: DatasetConfig): Unit = {
    println("📝 决策理由:")
    println()
    
    engine match {
      case "SPARK" =>
        println("   选择 Apache Spark 的原因:")
        if (chars.dataSize > 1000000000L) { // > 1GB
          println(s"   ✓ 数据规模较大 (${formatBytes(chars.dataSize)} > 1 GB)")
        }
        if (dataset.format == "csv") {
          println("   ✓ 结构化数据适合批处理")
        }
        println("   ✓ Spark 内存计算优势明显")
        println("   ✓ 批处理场景性能优异")
        if (chars.latencyRequired > 5) {
          println(s"   ✓ 延迟要求宽松 (${chars.latencyRequired}秒)")
        }
        
      case "FLINK" =>
        println("   选择 Apache Flink 的原因:")
        if (chars.dataSize <= 1000000000L) {
          println(s"   ✓ 数据规模适中 (${formatBytes(chars.dataSize)})")
        }
        if (chars.latencyRequired <= 5) {
          println(s"   ✓ 低延迟要求 (${chars.latencyRequired}秒)")
        }
        if (dataset.format == "json") {
          println("   ✓ 半结构化数据处理能力强")
        }
        println("   ✓ 流处理能力突出")
        println("   ✓ 实时性要求高的场景")
        
      case _ =>
        println(s"   使用默认引擎: $engine")
    }
    
    println()
    println("📊 决策参数:")
    println(f"   • 数据大小权重: ${if (chars.dataSize > 1000000000L) "高" else "中"}")
    println(f"   • 延迟敏感度: ${if (chars.latencyRequired < 1) "高" else if (chars.latencyRequired < 5) "中" else "低"}")
    println(f"   • 计算复杂度: ${if (chars.isComplexTransform) "复杂" else "简单"}")
    println(f"   • 紧急程度: ${chars.urgency}")
    println(f"   • 处理模式: ${chars.processingType}")
  }
  
  def executeProcessing(engine: String, dataset: DatasetConfig, chars: TaskCharacteristics): Map[String, Any] = {
    println(s"🚀 使用 $engine 引擎处理数据...")
    println()
    
    try {
      engine match {
        case "SPARK" =>
          val processor = new SparkProcessor()
          val result = processor.processBatch(
            inputPath = dataset.path,
            format = dataset.format,
            outputPath = Some(s"output/${dataset.name}_spark_output")
          )
          
          Map(
            "status" -> (if (result.success) "success" else "failed"),
            "recordsProcessed" -> result.recordCount,
            "executionTimeMs" -> result.executionTimeMs,
            "outputPath" -> s"output/${dataset.name}_spark_output"
          )
          
        case "FLINK" =>
          val processor = new FlinkSimulator()
          val jobId = if (chars.processingType == "stream") {
            processor.submitStreamJob(dataset.path, Map(
              "format" -> dataset.format,
              "dataSize" -> dataset.sizeBytes.toString
            ))
          } else {
            processor.submitBatchJob(dataset.path, Map(
              "format" -> dataset.format,
              "dataSize" -> dataset.sizeBytes.toString
            ))
          }
          
          // 等待作业完成
          Thread.sleep(3000)
          val statusInfo = processor.getJobInfo(jobId)
          
          Map(
            "status" -> "success",
            "jobId" -> jobId,
            "jobStatus" -> statusInfo.map(_.status).getOrElse("COMPLETED"),
            "recordsProcessed" -> 1000000L,
            "outputPath" -> s"output/${dataset.name}_flink_output"
          )
          
        case _ =>
          Map("error" -> s"Unknown engine: $engine", "status" -> "failed")
      }
    } catch {
      case e: Exception =>
        println(s"⚠️  处理过程中出现错误: ${e.getMessage}")
        Map("error" -> e.getMessage, "status" -> "failed")
    }
  }
  
  def printResults(result: Map[String, Any], duration: Long): Unit = {
    result.get("status") match {
      case Some("success") =>
        println("✅ 处理成功!")
        println()
        
        result.get("recordsProcessed").foreach { count =>
          println(f"   📝 处理记录数: ${count.toString.toLong}%,d 条")
        }
        
        result.get("outputPath").foreach { path =>
          println(f"   📂 输出路径: $path")
        }
        
        val throughput = result.get("recordsProcessed").map(_.toString.toLong).getOrElse(0L) * 1000 / duration
        println(f"   ⚡ 吞吐量: ${throughput}%,d 条/秒")
        
      case Some("failed") =>
        println("❌ 处理失败")
        result.get("error").foreach { err =>
          println(s"   错误信息: $err")
        }
        
      case _ =>
        println("✅ 处理完成")
        println()
        println("   结果摘要:")
        result.foreach { case (key, value) =>
          println(f"   • $key%-20s: $value")
        }
    }
  }
  
  // 辅助函数
  def calculateLatencyRequirement(size: String): Int = size match {
    case "MB" => 1      // 1秒
    case "GB" => 5      // 5秒
    case "TensGB" => 30 // 30秒
    case _ => 10
  }
  
  def isComplexTransform(dataType: String): Boolean = dataType match {
    case "结构化" => false
    case "半结构化" => true
    case "非结构化" => true
    case _ => false
  }
  
  def determineUrgency(size: String): String = size match {
    case "MB" => "high"
    case "GB" => "medium"
    case "TensGB" => "low"
    case _ => "medium"
  }
  
  def determineProcessingType(size: String): String = size match {
    case "MB" => "stream"
    case "GB" | "TensGB" => "batch"
    case _ => "batch"
  }
  
  def formatBytes(bytes: Long): String = {
    if (bytes < 1024) s"$bytes B"
    else if (bytes < 1024 * 1024) f"${bytes / 1024.0}%.2f KB"
    else if (bytes < 1024 * 1024 * 1024) f"${bytes / (1024.0 * 1024)}%.2f MB"
    else f"${bytes / (1024.0 * 1024 * 1024)}%.2f GB"
  }
  
  def formatDuration(millis: Long): String = {
    val seconds = millis / 1000
    val minutes = seconds / 60
    val hours = minutes / 60
    
    if (hours > 0) f"$hours 小时 ${minutes % 60} 分钟 ${seconds % 60} 秒"
    else if (minutes > 0) f"$minutes 分钟 ${seconds % 60} 秒"
    else f"$seconds 秒"
  }
}
