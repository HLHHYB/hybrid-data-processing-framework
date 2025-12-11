package com.framework.exchange

import com.typesafe.scalalogging.LazyLogging

/**
 * 格式转换器独立测试
 * 只测试格式转换功能，不依赖外部服务
 */
object FormatConverterTest extends App with LazyLogging {
  
      // logger.info("=== 格式转换器独立功能测试 ===")
  
  // 测试数据
  val sampleJsonData = """[
    {"id": 1, "name": "Alice", "age": 25, "city": "Beijing"},
    {"id": 2, "name": "Bob", "age": 30, "city": "Shanghai"},
    {"id": 3, "name": "Charlie", "age": 28, "city": "Guangzhou"}
  ]"""
  
  testJsonToCsv()
  testCsvToJson()
  testSparkFormat()
  testFlinkFormat()
  testDataValidation()
  testDataStats()
  testBatchConversion()
  testDataCleaning()
  
      // logger.info("✓ 格式转换器测试全部完成")
  
  def testJsonToCsv(): Unit = {
      // logger.info("--- 测试JSON到CSV转换 ---")
    
    FormatConverter.jsonToCsv(sampleJsonData, includeHeader = true) match {
      case scala.util.Success(csv) =>
      // logger.info("✓ JSON到CSV转换成功")
      // logger.info("CSV输出:")
        csv.split("\n").take(3).foreach(line => logger.info(s"  $line"))
      // logger.info(s"  ... (共${csv.split("\n").length}行)")
        
      case scala.util.Failure(ex) =>
      // logger.error(s"✗ JSON到CSV转换失败: ${ex.getMessage}")
    }
  }
  
  def testCsvToJson(): Unit = {
      // logger.info("--- 测试CSV到JSON转换 ---")
    
    val csvData = """id,name,age,city
1,Alice,25,Beijing
2,Bob,30,Shanghai
3,Charlie,28,Guangzhou"""
    
    FormatConverter.csvToJson(csvData, hasHeader = true) match {
      case scala.util.Success(json) =>
      // logger.info("✓ CSV到JSON转换成功")
      // logger.info(s"JSON输出: ${json.take(100)}...")
        
      case scala.util.Failure(ex) =>
      // logger.error(s"✗ CSV到JSON转换失败: ${ex.getMessage}")
    }
  }
  
  def testSparkFormat(): Unit = {
      // logger.info("--- 测试Spark格式转换 ---")
    
    FormatConverter.toSparkFormat(sampleJsonData) match {
      case scala.util.Success(sparkData) =>
      // logger.info("✓ Spark格式转换成功")
      // logger.info(s"Spark格式: ${sparkData.take(100)}...")
        
      case scala.util.Failure(ex) =>
      // logger.error(s"✗ Spark格式转换失败: ${ex.getMessage}")
    }
  }
  
  def testFlinkFormat(): Unit = {
      // logger.info("--- 测试Flink格式转换 ---")
    
    FormatConverter.toFlinkFormat(sampleJsonData, addTimestamp = true) match {
      case scala.util.Success(flinkData) =>
      // logger.info("✓ Flink格式转换成功（包含时间戳）")
      // logger.info(s"Flink格式: ${flinkData.take(150)}...")
        
      case scala.util.Failure(ex) =>
      // logger.error(s"✗ Flink格式转换失败: ${ex.getMessage}")
    }
  }
  
  def testDataValidation(): Unit = {
      // logger.info("--- 测试数据格式验证 ---")
    
    val isValidJson = FormatConverter.validateFormat(sampleJsonData, FormatConverter.JSONFormat)
    val isValidCsv = FormatConverter.validateFormat("id,name,age\n1,Alice,25", FormatConverter.CSVFormat)
    val isInvalidJson = FormatConverter.validateFormat("invalid json", FormatConverter.JSONFormat)
    
      // logger.info(s"JSON格式验证 (有效数据): $isValidJson ${if (isValidJson) "✓" else "✗"}")
      // logger.info(s"CSV格式验证 (有效数据): $isValidCsv ${if (isValidCsv) "✓" else "✗"}")
      // logger.info(s"JSON格式验证 (无效数据): $isInvalidJson ${if (!isInvalidJson) "✓" else "✗"}")
  }
  
  def testDataStats(): Unit = {
      // logger.info("--- 测试数据统计 ---")
    
    val stats = FormatConverter.getDataStats(sampleJsonData)
      // logger.info(s"数据统计结果: $stats")
    
    if (stats.format == "JSON" && stats.recordCount == 3) {
      // logger.info("✓ 数据统计正确")
    } else {
      // logger.warn("✗ 数据统计可能有误")
    }
  }
  
  def testBatchConversion(): Unit = {
      // logger.info("--- 测试批量转换 ---")
    
    val dataList = List(
      """{"id": 1, "value": "test1"}""",
      """{"id": 2, "value": "test2"}""",
      """{"id": 3, "value": "test3"}"""
    )
    
    FormatConverter.batchConvert(dataList, FormatConverter.JSONFormat, FormatConverter.CSVFormat) match {
      case scala.util.Success(convertedList) =>
      // logger.info(s"✓ 批量转换成功，转换了 ${convertedList.size} 条记录")
        convertedList.take(2).foreach(csv => logger.info(s"  转换结果: $csv"))
        
      case scala.util.Failure(ex) =>
      // logger.error(s"✗ 批量转换失败: ${ex.getMessage}")
    }
  }
  
  def testDataCleaning(): Unit = {
      // logger.info("--- 测试数据清洗 ---")
    
    // 包含BOM标记和多余空白的脏数据
    val dirtyData = "  \uFEFF" + sampleJsonData + "  \r\n  "
    
    FormatConverter.cleanAndNormalize(dirtyData) match {
      case scala.util.Success(cleanData) =>
      // logger.info(s"✓ 数据清洗成功")
      // logger.info(s"原始长度: ${dirtyData.length}, 清洗后长度: ${cleanData.length}")
        
        if (cleanData.length < dirtyData.length) {
      // logger.info("✓ 成功移除了多余字符")
        }
        
      case scala.util.Failure(ex) =>
      // logger.error(s"✗ 数据清洗失败: ${ex.getMessage}")
    }
  }
}