package com.framework.ingestion

import org.json4s._
import org.json4s.jackson.JsonMethods
import com.framework.utils.LoggerUtil
import scala.util.{Try, Success, Failure}
import scala.collection.mutable

/**
 * 数据解析器trait，定义统一的数据解析接口
 */
trait DataParser {
  /**
   * 解析数据字符串为键值对映射
   * 
   * @param data 原始数据字符串
   * @return 解析后的键值对映射
   */
  def parse(data: String): Map[String, Any]
  
  /**
   * 验证数据格式是否有效
   * 
   * @param data 原始数据字符串
   * @return 是否为有效格式
   */
  def isValidFormat(data: String): Boolean
  
  /**
   * 获取解析器类型名称
   */
  def parserType: String
}

/**
 * JSON数据解析器
 */
object JSONParser extends DataParser {
  
  implicit val formats: Formats = DefaultFormats
  
  override val parserType: String = "JSON"
  
  override def parse(data: String): Map[String, Any] = {
    LoggerUtil.info("JSONParser", "Parse", s"开始解析JSON数据，长度: ${if (data != null) data.length else 0}")
    
    if (data == null || data.trim.isEmpty) {
      LoggerUtil.warn("JSONParser", "Parse", "JSON数据为空")
      return Map.empty
    }
    
    LoggerUtil.withTimer("JSONParser", "ParseJSON") {
      Try {
        val json = JsonMethods.parse(data.trim)
        val result = jsonToMap(json)
        LoggerUtil.info("JSONParser", "Parse", s"成功解析JSON数据，字段数量: ${result.size}")
        result
      } match {
        case Success(result) => result
        case Failure(exception) =>
          LoggerUtil.error("JSONParser", "Parse", s"解析JSON数据失败: ${exception.getMessage}", exception)
          throw new IllegalArgumentException(s"无效的JSON格式: ${exception.getMessage}", exception)
      }
    }
  }
  
  override def isValidFormat(data: String): Boolean = {
    if (data == null || data.trim.isEmpty) return false
    
    Try {
      JsonMethods.parse(data.trim)
      true
    } match {
      case Success(_) => true
      case Failure(_) => false
    }
  }
  
  /**
   * 将JSON AST转换为Map
   */
  private def jsonToMap(json: JValue): Map[String, Any] = {
    def extractValue(value: JValue): Any = {
      value match {
        case JString(s) => s
        case JDouble(num) => num
        case JDecimal(num) => num.toDouble
        case JLong(num) => num
        case JInt(num) => num.toLong
        case JBool(value) => value
        case JNull => null
        case JNothing => null
        case JArray(list) => list.map(extractValue)
        case JObject(obj) => obj.map { case (key, value) => key -> extractValue(value) }.toMap
      }
    }
    
    json match {
      case JObject(fields) =>
        fields.map { case (key, value) => key -> extractValue(value) }.toMap
      case JArray(list) =>
        list.zipWithIndex.map { case (value, index) => 
          s"item_$index" -> extractValue(value) 
        }.toMap
      case other =>
        Map("value" -> extractValue(other))
    }
  }
  
  /**
   * 解析JSON数组
   */
  def parseArray(data: String): List[Map[String, Any]] = {
    if (data == null || data.trim.isEmpty) {
      return List.empty
    }
    
    Try {
      val json = JsonMethods.parse(data.trim)
      val result = json match {
        case JArray(list) =>
          list.map(jsonToMap)
        case obj =>
          List(jsonToMap(obj))
      }
      // LoggerUtil.debug("JSONParser", "ParseArray", s"成功解析JSON数组，元素数量: ${result.size}")
      result
    } match {
      case Success(result) => result
      case Failure(exception) =>
        // LoggerUtil.error("JSONParser", "ParseArray", s"解析JSON数组失败: ${exception.getMessage}", Some(exception))
        throw new IllegalArgumentException(s"无效的JSON数组格式: ${exception.getMessage}", exception)
    }
  }
}

/**
 * CSV数据解析器
 */
object CSVParser extends DataParser {
  
  override val parserType: String = "CSV"
  
  // 默认分隔符
  private val defaultSeparator = ","
  private val defaultQuote = "\""
  
  override def parse(data: String): Map[String, Any] = {
    LoggerUtil.info("CSVParser", "Parse", s"开始解析CSV数据，长度: ${if (data != null) data.length else 0}")
    LoggerUtil.withTimer("CSVParser", "ParseCSV") {
      parseWithHeaders(data, separator = defaultSeparator)
    }
  }
  
  override def isValidFormat(data: String): Boolean = {
    if (data == null || data.trim.isEmpty) return false
    
    Try {
      val lines = data.trim.split("\n")
      if (lines.isEmpty) return false
      
      // 检查是否至少有一行数据
      lines.length >= 1 && lines(0).contains(defaultSeparator)
    } match {
      case Success(result) => result
      case Failure(_) => false
    }
  }
  
  /**
   * 解析CSV数据（带表头）
   */
  def parseWithHeaders(data: String, separator: String = defaultSeparator): Map[String, Any] = {
    if (data == null || data.trim.isEmpty) {
      LoggerUtil.warn("CSVParser", "ParseWithHeaders", "CSV数据为空")
      return Map.empty
    }
    
    Try {
      val lines = data.trim.split("\n").map(_.trim).filter(_.nonEmpty)
      
      if (lines.isEmpty) {
        return Map.empty
      }
      
      if (lines.length == 1) {
        // 只有表头，没有数据
        val headers = parseLine(lines(0), separator)
        return headers.zipWithIndex.map { case (header, index) => 
          s"header_$index" -> header 
        }.toMap
      }
      
      // 解析表头和第一行数据
      val headers = parseLine(lines(0), separator)
      val firstRow = parseLine(lines(1), separator)
      
      // 创建键值对映射
      val result = mutable.Map[String, Any]()
      
      headers.zipWithIndex.foreach { case (header, index) =>
        val value = if (index < firstRow.length) {
          tryConvertType(firstRow(index))
        } else {
          null
        }
        result(header) = value
      }
      
      // 如果有多行数据，添加行数信息
      if (lines.length > 2) {
        result("_total_rows") = lines.length - 1
        result("_has_multiple_rows") = true
      }
      
      LoggerUtil.info("CSVParser", "ParseWithHeaders", s"成功解析CSV数据，字段数量: ${result.size}")
      result.toMap
      
    } match {
      case Success(result) => result
      case Failure(exception) =>
        LoggerUtil.error("CSVParser", "ParseWithHeaders", s"解析CSV数据失败: ${exception.getMessage}", exception)
        throw new IllegalArgumentException(s"无效的CSV格式: ${exception.getMessage}", exception)
    }
  }
  
  /**
   * 解析CSV数据为列表
   */
  def parseToList(data: String, separator: String = defaultSeparator, hasHeaders: Boolean = true): List[Map[String, Any]] = {
    if (data == null || data.trim.isEmpty) {
      return List.empty
    }
    
    Try {
      val lines = data.trim.split("\n").map(_.trim).filter(_.nonEmpty)
      
      if (lines.isEmpty) {
        return List.empty
      }
      
      val (headers, dataLines) = if (hasHeaders) {
        val h = parseLine(lines(0), separator)
        val d = lines.drop(1)
        (h, d)
      } else {
        val firstRow = parseLine(lines(0), separator)
        val h = firstRow.zipWithIndex.map { case (_, index) => s"column_$index" }
        (h, lines)
      }
      
      val result = dataLines.map { line =>
        val values = parseLine(line, separator)
        val row = mutable.Map[String, Any]()
        
        headers.zipWithIndex.foreach { case (header, index) =>
          val value = if (index < values.length) {
            tryConvertType(values(index))
          } else {
            null
          }
          row(header) = value
        }
        
        row.toMap
      }.toList
      
      // logger.debug(s"成功解析CSV数据为列表，行数: ${result.size}")
      result
      
    } match {
      case Success(result) => result
      case Failure(exception) =>
      // logger.error(s"解析CSV数据为列表失败: ${exception.getMessage}", exception)
        throw new IllegalArgumentException(s"无效的CSV格式: ${exception.getMessage}", exception)
    }
  }
  
  /**
   * 解析CSV行，处理引号和转义
   */
  private def parseLine(line: String, separator: String): Array[String] = {
    val result = mutable.ArrayBuffer[String]()
    var current = new StringBuilder()
    var inQuotes = false
    var i = 0
    
    while (i < line.length) {
      val char = line(i)
      
      if (char == '"') {
        if (inQuotes && i + 1 < line.length && line(i + 1) == '"') {
          // 转义的引号
          current.append('"')
          i += 1
        } else {
          // 切换引号状态
          inQuotes = !inQuotes
        }
      } else if (char.toString == separator && !inQuotes) {
        // 分隔符
        result += current.toString().trim
        current = new StringBuilder()
      } else {
        current.append(char)
      }
      
      i += 1
    }
    
    result += current.toString().trim
    result.toArray
  }
  
  /**
   * 尝试将字符串转换为合适的类型
   */
  private def tryConvertType(value: String): Any = {
    if (value == null || value.trim.isEmpty) {
      return null
    }
    
    val trimmed = value.trim
    
    // 尝试转换为数字
    Try(trimmed.toLong) match {
      case Success(longValue) => longValue
      case Failure(_) =>
        Try(trimmed.toDouble) match {
          case Success(doubleValue) => doubleValue
          case Failure(_) =>
            // 尝试转换为布尔值
            trimmed.toLowerCase match {
              case "true" | "yes" | "1" => true
              case "false" | "no" | "0" => false
              case _ => trimmed
            }
        }
    }
  }
}

/**
 * Avro数据解析器（简化实现，主要处理JSON序列化的Avro数据）
 */
object AvroParser extends DataParser {
  
  override val parserType: String = "AVRO"
  
  override def parse(data: String): Map[String, Any] = {
    LoggerUtil.info("AvroParser", "Parse", s"开始解析Avro数据，长度: ${if (data != null) data.length else 0}")
    
    if (data == null || data.trim.isEmpty) {
      LoggerUtil.warn("AvroParser", "Parse", "Avro数据为空")
      return Map.empty
    }
    
    LoggerUtil.withTimer("AvroParser", "ParseAvro") {
      // 简化实现：假设Avro数据已经序列化为JSON格式
      // 在实际生产环境中，应该使用Apache Avro库进行反序列化
      Try {
        // 尝试作为JSON解析
        JSONParser.parse(data)
      } match {
        case Success(result) =>
          LoggerUtil.info("AvroParser", "Parse", s"成功解析Avro数据（JSON格式），字段数量: ${result.size}")
          result
        case Failure(_) =>
          // 如果不是JSON格式，尝试其他解析方式
          parseAvroLikeFormat(data)
      }
    }
  }
  
  override def isValidFormat(data: String): Boolean = {
    if (data == null || data.trim.isEmpty) return false
    
    // 简化验证：检查是否为JSON格式或包含Avro特征
    JSONParser.isValidFormat(data) || data.contains("\"type\"") || data.contains("\"schema\"")
  }
  
  /**
   * 解析类Avro格式的数据
   */
  private def parseAvroLikeFormat(data: String): Map[String, Any] = {
    Try {
      // 简化实现：假设数据格式为 key=value 形式，用换行符分隔
      val lines = data.trim.split("\n").map(_.trim).filter(_.nonEmpty)
      val result = mutable.Map[String, Any]()
      
      lines.foreach { line =>
        if (line.contains("=")) {
          val Array(key, value) = line.split("=", 2)
          result(key.trim) = tryConvertAvroValue(value.trim)
        }
      }
      
      if (result.nonEmpty) {
      // logger.debug(s"成功解析类Avro格式数据，字段数量: ${result.size}")
        result.toMap
      } else {
        // 如果无法解析，返回原始数据
        Map("raw_data" -> data, "format" -> "unknown_avro")
      }
      
    } match {
      case Success(result) => result
      case Failure(exception) =>
      // logger.error(s"解析Avro数据失败: ${exception.getMessage}", exception)
        throw new IllegalArgumentException(s"无效的Avro格式: ${exception.getMessage}", exception)
    }
  }
  
  /**
   * 尝试转换Avro值类型
   */
  private def tryConvertAvroValue(value: String): Any = {
    if (value == null || value.trim.isEmpty) {
      return null
    }
    
    val trimmed = value.trim
    
    // 移除可能的引号
    val unquoted = if (trimmed.startsWith("\"") && trimmed.endsWith("\"")) {
      trimmed.substring(1, trimmed.length - 1)
    } else {
      trimmed
    }
    
    // 尝试类型转换
    Try(unquoted.toLong) match {
      case Success(longValue) => longValue
      case Failure(_) =>
        Try(unquoted.toDouble) match {
          case Success(doubleValue) => doubleValue
          case Failure(_) =>
            unquoted.toLowerCase match {
              case "true" => true
              case "false" => false
              case "null" => null
              case _ => unquoted
            }
        }
    }
  }
}

/**
 * 数据解析器工厂类
 */
object DataParserFactory {
  
  /**
   * 根据数据格式获取相应的解析器
   */
  def getParser(format: DataFormat): DataParser = {
    format match {
      case JSON => JSONParser
      case CSV => CSVParser
      case AVRO => AvroParser
      case _ =>
        LoggerUtil.warn("DataParserFactory", "GetParser", s"不支持的数据格式: $format，使用JSON解析器作为默认")
        JSONParser
    }
  }
  
  /**
   * 根据字符串格式名称获取解析器
   */
  def getParser(formatName: String): DataParser = {
    formatName.toUpperCase match {
      case "JSON" => JSONParser
      case "CSV" => CSVParser
      case "AVRO" => AvroParser
      case _ =>
      // logger.warn(s"不支持的数据格式名称: $formatName，使用JSON解析器作为默认")
        JSONParser
    }
  }
  
  /**
   * 自动检测数据格式并返回相应解析器
   */
  def detectAndGetParser(data: String): DataParser = {
    if (data == null || data.trim.isEmpty) {
      // logger.warn("数据为空，返回JSON解析器作为默认")
      return JSONParser
    }
    
    val trimmed = data.trim
    
    // 检测JSON格式
    if (JSONParser.isValidFormat(trimmed)) {
      // logger.debug("检测到JSON格式")
      return JSONParser
    }
    
    // 检测CSV格式
    if (CSVParser.isValidFormat(trimmed)) {
      // logger.debug("检测到CSV格式")
      return CSVParser
    }
    
    // 检测Avro格式
    if (AvroParser.isValidFormat(trimmed)) {
      // logger.debug("检测到Avro格式")
      return AvroParser
    }
    
      // logger.warn("无法自动检测数据格式，使用JSON解析器作为默认")
    JSONParser
  }
  
  /**
   * 获取所有支持的解析器列表
   */
  def getAllParsers: List[DataParser] = {
    List(JSONParser, CSVParser, AvroParser)
  }
  
  /**
   * 获取所有支持的格式名称
   */
  def getSupportedFormats: List[String] = {
    List("JSON", "CSV", "AVRO")
  }
}