package com.framework.exchange

import com.typesafe.scalalogging.LazyLogging
import org.json4s._
import org.json4s.jackson.JsonMethods._
import org.json4s.JsonDSL._
import scala.util.{Try, Success, Failure}
import scala.collection.mutable
import java.text.SimpleDateFormat
import java.util.Date

/**
 * 数据格式转换器
 * 负责在Spark和Flink之间进行数据格式转换
 * 
 * 功能：
 * - JSON ↔ CSV 转换
 * - Spark DataFrame ↔ Flink DataStream 兼容格式
 * - 数据类型转换和验证
 * - 格式标准化
 */
object FormatConverter extends LazyLogging {
  
  implicit val formats: DefaultFormats.type = DefaultFormats
  
  // 支持的数据格式
  sealed trait DataFormat
  case object JSONFormat extends DataFormat
  case object CSVFormat extends DataFormat
  case object AVROFormat extends DataFormat
  
  /**
   * JSON转CSV
   * 
   * @param jsonData JSON数据字符串或JSON数组字符串
   * @param delimiter CSV分隔符，默认为逗号
   * @param includeHeader 是否包含表头
   * @return CSV格式字符串
   */
  def jsonToCsv(jsonData: String, delimiter: String = ",", includeHeader: Boolean = true): Try[String] = {
    try {
      // logger.debug(s"开始JSON到CSV转换，数据长度: ${jsonData.length}")
      
      val json = parse(jsonData)
      
      json match {
        case JArray(items) =>
          // JSON数组转CSV
          arrayToCsv(items, delimiter, includeHeader)
          
        case obj: JObject =>
          // 单个JSON对象转CSV
          val csvHeader = if (includeHeader) {
            obj.obj.map(_._1).mkString(delimiter) + "\n"
          } else ""
          
          val csvRow = obj.obj.map { case (_, value) =>
            formatCsvValue(value)
          }.mkString(delimiter)
          
          Success(csvHeader + csvRow)
          
        case _ =>
          Failure(new IllegalArgumentException("不支持的JSON格式，必须是对象或数组"))
      }
      
    } catch {
      case ex: Exception =>
      // logger.error(s"JSON到CSV转换失败: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  /**
   * CSV转JSON
   * 
   * @param csvData CSV数据字符串
   * @param delimiter CSV分隔符，默认为逗号
   * @param hasHeader 是否包含表头
   * @param customHeaders 自定义表头，当hasHeader=false时使用
   * @return JSON数组字符串
   */
  def csvToJson(csvData: String, delimiter: String = ",", hasHeader: Boolean = true, customHeaders: Option[List[String]] = None): Try[String] = {
    try {
      // logger.debug(s"开始CSV到JSON转换，数据长度: ${csvData.length}")
      
      val lines = csvData.split("\n").map(_.trim).filter(_.nonEmpty)
      if (lines.isEmpty) {
        return Success("[]")
      }
      
      val (headers, dataLines) = if (hasHeader) {
        (parseCsvLine(lines.head, delimiter), lines.tail)
      } else {
        val headers = customHeaders.getOrElse {
          val firstLine = parseCsvLine(lines.head, delimiter)
          (1 to firstLine.length).map(i => s"column_$i").toList
        }
        (headers, lines)
      }
      
      val jsonArray = dataLines.map { line =>
        val values = parseCsvLine(line, delimiter)
        val jsonObj = headers.zip(values).map { case (header, value) =>
          header -> inferAndConvertValue(value)
        }.toMap
        
        JObject(jsonObj.toList.map { case (k, v) => JField(k, v) })
      }
      
      val result = compact(render(JArray(jsonArray.toList)))
      // logger.debug(s"CSV到JSON转换完成，生成 ${jsonArray.length} 条记录")
      Success(result)
      
    } catch {
      case ex: Exception =>
      // logger.error(s"CSV到JSON转换失败: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  /**
   * 转换为Spark DataFrame兼容格式
   * 生成结构化的JSON格式，适合Spark读取
   * 
   * @param data 原始数据
   * @param schema 可选的schema定义
   * @return Spark兼容的JSON格式
   */
  def toSparkFormat(data: String, schema: Option[Map[String, String]] = None): Try[String] = {
    try {
      // logger.debug("转换为Spark兼容格式")
      
      val json = parse(data)
      val sparkCompatible = json match {
        case JArray(items) =>
          val processedItems = items.map(processForSpark)
          JArray(processedItems)
          
        case obj: JObject =>
          processForSpark(obj)
          
        case _ =>
          throw new IllegalArgumentException("不支持的数据格式")
      }
      
      val result = compact(render(sparkCompatible))
      // logger.debug("Spark格式转换完成")
      Success(result)
      
    } catch {
      case ex: Exception =>
      // logger.error(s"Spark格式转换失败: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  /**
   * 转换为Flink DataStream兼容格式
   * 生成流式处理友好的JSON格式
   * 
   * @param data 原始数据
   * @param addTimestamp 是否添加时间戳
   * @return Flink兼容的JSON格式
   */
  def toFlinkFormat(data: String, addTimestamp: Boolean = true): Try[String] = {
    try {
      // logger.debug("转换为Flink兼容格式")
      
      val json = parse(data)
      val flinkCompatible = json match {
        case JArray(items) =>
          val processedItems = items.map(item => processForFlink(item, addTimestamp))
          JArray(processedItems)
          
        case obj: JObject =>
          processForFlink(obj, addTimestamp)
          
        case _ =>
          throw new IllegalArgumentException("不支持的数据格式")
      }
      
      val result = compact(render(flinkCompatible))
      // logger.debug("Flink格式转换完成")
      Success(result)
      
    } catch {
      case ex: Exception =>
      // logger.error(s"Flink格式转换失败: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  /**
   * 批量格式转换
   * 
   * @param dataList 数据列表
   * @param fromFormat 源格式
   * @param toFormat 目标格式
   * @return 转换后的数据列表
   */
  def batchConvert(dataList: List[String], fromFormat: DataFormat, toFormat: DataFormat): Try[List[String]] = {
    try {
      // logger.info(s"批量转换 ${dataList.size} 条数据，从 $fromFormat 到 $toFormat")
      
      val results = dataList.map { data =>
        convertFormat(data, fromFormat, toFormat) match {
          case Success(converted) => converted
          case Failure(ex) =>
      // logger.warn(s"单条数据转换失败: ${ex.getMessage}")
            throw ex
        }
      }
      
      // logger.info(s"批量转换完成，成功转换 ${results.size} 条数据")
      Success(results)
      
    } catch {
      case ex: Exception =>
      // logger.error(s"批量转换失败: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  /**
   * 数据格式验证
   * 
   * @param data 数据字符串
   * @param expectedFormat 期望的格式
   * @return 验证结果
   */
  def validateFormat(data: String, expectedFormat: DataFormat): Boolean = {
    try {
      expectedFormat match {
        case JSONFormat =>
          parse(data)
          true
          
        case CSVFormat =>
          // 简单的CSV验证：检查是否包含分隔符且行数合理
          val lines = data.split("\n").filter(_.trim.nonEmpty)
          lines.nonEmpty && lines.forall(_.contains(","))
          
        case AVROFormat =>
          // 这里可以添加Avro格式验证逻辑
      // logger.warn("Avro格式验证暂未实现")
          true
      }
    } catch {
      case ex: Exception =>
      // logger.debug(s"格式验证失败: ${ex.getMessage}")
        false
    }
  }
  
  /**
   * 数据清洗和标准化
   * 
   * @param data 原始数据
   * @return 清洗后的数据
   */
  def cleanAndNormalize(data: String): Try[String] = {
    try {
      // logger.debug("开始数据清洗和标准化")
      
      // 基本清洗
      var cleaned = data.trim
      
      // 移除BOM标记
      if (cleaned.startsWith("\uFEFF")) {
        cleaned = cleaned.substring(1)
      }
      
      // 标准化换行符
      cleaned = cleaned.replaceAll("\r\n", "\n").replaceAll("\r", "\n")
      
      // 移除多余空白
      cleaned = cleaned.replaceAll(" +", " ")
      
      // 如果是JSON，进行格式化
      if (validateFormat(cleaned, JSONFormat)) {
        val json = parse(cleaned)
        cleaned = compact(render(json))
      }
      
      // logger.debug("数据清洗和标准化完成")
      Success(cleaned)
      
    } catch {
      case ex: Exception =>
      // logger.error(s"数据清洗失败: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  /**
   * 获取数据统计信息
   * 
   * @param data 数据字符串
   * @return 统计信息
   */
  def getDataStats(data: String): DataStats = {
    try {
      val size = data.length
      val lines = data.split("\n").length
      
      val format = if (validateFormat(data, JSONFormat)) {
        "JSON"
      } else if (validateFormat(data, CSVFormat)) {
        "CSV"
      } else {
        "UNKNOWN"
      }
      
      val recordCount = format match {
        case "JSON" =>
          Try {
            val json = parse(data)
            json match {
              case JArray(items) => items.length
              case _: JObject => 1
              case _ => 0
            }
          }.getOrElse(0)
          
        case "CSV" =>
          val dataLines = data.split("\n").filter(_.trim.nonEmpty)
          if (dataLines.nonEmpty) dataLines.length - 1 else 0 // 减去表头
          
        case _ => 0
      }
      
      DataStats(
        format = format,
        sizeBytes = size,
        recordCount = recordCount,
        lineCount = lines
      )
      
    } catch {
      case ex: Exception =>
      // logger.warn(s"获取数据统计失败: ${ex.getMessage}")
        DataStats("ERROR", 0, 0, 0)
    }
  }
  
  // ==================== 私有方法 ====================
  
  private def arrayToCsv(items: List[JValue], delimiter: String, includeHeader: Boolean): Try[String] = {
    if (items.isEmpty) {
      return Success("")
    }
    
    // 从第一个对象提取字段名作为表头
    val firstItem = items.head
    val headers = firstItem match {
      case obj: JObject => obj.obj.map(_._1)
      case _ => return Failure(new IllegalArgumentException("JSON数组必须包含对象"))
    }
    
    val csvHeader = if (includeHeader) {
      headers.mkString(delimiter) + "\n"
    } else ""
    
    val csvRows = items.map {
      case obj: JObject =>
        headers.map { header =>
          val value = obj.obj.find(_._1 == header).map(_._2).getOrElse(JNull)
          formatCsvValue(value)
        }.mkString(delimiter)
      case _ =>
        throw new IllegalArgumentException("JSON数组必须包含对象")
    }
    
    Success(csvHeader + csvRows.mkString("\n"))
  }
  
  private def formatCsvValue(value: JValue): String = {
    value match {
      case JString(s) => if (s.contains(",") || s.contains("\"") || s.contains("\n")) {
        "\"" + s.replace("\"", "\"\"") + "\""
      } else s
      case JInt(i) => i.toString
      case JDouble(d) => d.toString
      case JBool(b) => b.toString
      case JNull => ""
      case _ => compact(render(value))
    }
  }
  
  private def parseCsvLine(line: String, delimiter: String): List[String] = {
    val result = mutable.ListBuffer[String]()
    var current = new StringBuilder()
    var inQuotes = false
    var i = 0
    
    while (i < line.length) {
      val char = line.charAt(i)
      
      if (char == '"') {
        if (inQuotes && i + 1 < line.length && line.charAt(i + 1) == '"') {
          // 转义的引号
          current.append('"')
          i += 2
        } else {
          // 切换引号状态
          inQuotes = !inQuotes
          i += 1
        }
      } else if (char.toString == delimiter && !inQuotes) {
        // 分隔符
        result += current.toString()
        current.clear()
        i += 1
      } else {
        current.append(char)
        i += 1
      }
    }
    
    result += current.toString()
    result.toList
  }
  
  private def inferAndConvertValue(value: String): JValue = {
    val trimmed = value.trim
    
    if (trimmed.isEmpty) {
      JNull
    } else if (trimmed.equalsIgnoreCase("true") || trimmed.equalsIgnoreCase("false")) {
      JBool(trimmed.toBoolean)
    } else if (trimmed.matches("-?\\d+")) {
      JInt(trimmed.toLong)
    } else if (trimmed.matches("-?\\d+\\.\\d+")) {
      JDouble(trimmed.toDouble)
    } else {
      JString(trimmed)
    }
  }
  
  private def processForSpark(json: JValue): JValue = {
    json match {
      case obj: JObject =>
        // 确保字段名符合Spark要求（无特殊字符）
        val cleanedFields = obj.obj.map { case (key, value) =>
          val cleanKey = key.replaceAll("[^a-zA-Z0-9_]", "_")
          JField(cleanKey, processForSpark(value))
        }
        JObject(cleanedFields)
        
      case JArray(items) =>
        JArray(items.map(processForSpark))
        
      case other => other
    }
  }
  
  private def processForFlink(json: JValue, addTimestamp: Boolean): JValue = {
    json match {
      case obj: JObject =>
        val baseFields = obj.obj.map { case (key, value) =>
          JField(key, processForFlink(value, false))
        }
        
        val fieldsWithTimestamp = if (addTimestamp) {
          val timestamp = JField("event_time", JLong(System.currentTimeMillis()))
          timestamp :: baseFields
        } else {
          baseFields
        }
        
        JObject(fieldsWithTimestamp)
        
      case JArray(items) =>
        JArray(items.map(item => processForFlink(item, addTimestamp)))
        
      case other => other
    }
  }
  
  private def convertFormat(data: String, fromFormat: DataFormat, toFormat: DataFormat): Try[String] = {
    (fromFormat, toFormat) match {
      case (JSONFormat, CSVFormat) => jsonToCsv(data)
      case (CSVFormat, JSONFormat) => csvToJson(data)
      case (JSONFormat, JSONFormat) => Success(data)
      case (CSVFormat, CSVFormat) => Success(data)
      case _ => Failure(new UnsupportedOperationException(s"不支持从 $fromFormat 到 $toFormat 的转换"))
    }
  }
}

/**
 * 数据统计信息案例类
 */
case class DataStats(
  format: String,
  sizeBytes: Long,
  recordCount: Int,
  lineCount: Int
) {
  def sizeInKB: Double = sizeBytes / 1024.0
  def sizeInMB: Double = sizeBytes / (1024.0 * 1024.0)
  
  override def toString: String = {
    s"DataStats(format=$format, size=${sizeInKB.formatted("%.2f")}KB, records=$recordCount, lines=$lineCount)"
  }
}