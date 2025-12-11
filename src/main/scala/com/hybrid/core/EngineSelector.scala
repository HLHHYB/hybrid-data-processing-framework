package com.hybrid.core

/**
 * 数据特征类 - 用于智能引擎选择
 * 
 * @param dataSizeGB 数据大小（GB）
 * @param structuredDegree 结构化程度（0.0-1.0）
 * @param latencyRequirementSec 延迟要求（秒）
 * @param isBatch 是否为批处理
 */
case class DataCharacteristics(
  dataSizeGB: Double,
  structuredDegree: Double,
  latencyRequirementSec: Double,
  isBatch: Boolean
) {
  
  /**
   * 获取数据规模等级
   */
  def getSizeLevel: String = {
    if (dataSizeGB < 0.5) "small"
    else if (dataSizeGB < 5.0) "medium"
    else "large"
  }
  
  /**
   * 获取结构化等级
   */
  def getStructureLevel: String = {
    if (structuredDegree >= 0.8) "structured"
    else if (structuredDegree >= 0.3) "semi-structured"
    else "unstructured"
  }
  
  /**
   * 获取延迟等级
   */
  def getLatencyLevel: String = {
    if (latencyRequirementSec <= 10) "realtime"
    else if (latencyRequirementSec <= 60) "near-realtime"
    else "batch"
  }
}

/**
 * 引擎选择器 - 基于数据特征智能选择 Spark 或 Flink
 */
object EngineSelector {
  
  /**
   * 主要的引擎选择逻辑
   * 
   * 决策因素：
   * 1. 数据规模：大数据更适合 Spark
   * 2. 结构化程度：结构化数据 Spark 更优
   * 3. 延迟要求：低延迟需求适合 Flink
   * 4. 处理类型：批处理适合 Spark，流处理适合 Flink
   */
  def selectEngine(characteristics: DataCharacteristics): String = {
    var sparkScore = 0.0
    var flinkScore = 0.0
    
    // 因素1: 数据规模 (权重: 35%)
    if (characteristics.dataSizeGB > 1.0) {
      sparkScore += 0.35
    } else {
      flinkScore += 0.35
    }
    
    // 因素2: 结构化程度 (权重: 25%)
    if (characteristics.structuredDegree > 0.5) {
      sparkScore += 0.25
    } else {
      flinkScore += 0.25
    }
    
    // 因素3: 延迟要求 (权重: 20%)
    if (characteristics.latencyRequirementSec > 30) {
      sparkScore += 0.20
    } else {
      flinkScore += 0.20
    }
    
    // 因素4: 处理类型 (权重: 20%)
    if (characteristics.isBatch) {
      sparkScore += 0.20
    } else {
      flinkScore += 0.20
    }
    
    // 返回得分较高的引擎
    if (sparkScore >= flinkScore) "spark" else "flink"
  }
  
  /**
   * 获取详细的选择理由
   */
  def getSelectionReason(characteristics: DataCharacteristics, selectedEngine: String): List[String] = {
    val reasons = scala.collection.mutable.ListBuffer[String]()
    
    if (selectedEngine == "spark") {
      if (characteristics.dataSizeGB > 1.0) {
        reasons += s"数据规模较大 (${characteristics.dataSizeGB} GB > 1 GB)"
        reasons += "  → Spark 的内存计算优势明显"
      }
      
      if (characteristics.structuredDegree > 0.5) {
        reasons += f"数据结构化程度高 (${characteristics.structuredDegree * 100}%.0f%%)"
        reasons += "  → Spark SQL 可以高效处理结构化数据"
      }
      
      if (characteristics.isBatch) {
        reasons += "批处理场景"
        reasons += "  → Spark 批处理性能优秀"
      }
      
      if (characteristics.latencyRequirementSec > 30) {
        reasons += s"延迟要求宽松 (${characteristics.latencyRequirementSec} 秒)"
        reasons += "  → 可以充分利用 Spark 的优化"
      }
    } else {
      if (characteristics.dataSizeGB < 1.0) {
        reasons += s"数据规模较小 (${characteristics.dataSizeGB} GB < 1 GB)"
        reasons += "  → Flink 启动快速，适合小数据"
      }
      
      if (characteristics.structuredDegree < 0.5) {
        reasons += f"数据结构化程度低 (${characteristics.structuredDegree * 100}%.0f%%)"
        reasons += "  → Flink 灵活的数据流处理能力"
      }
      
      if (!characteristics.isBatch) {
        reasons += "流处理场景"
        reasons += "  → Flink 流处理是其核心优势"
      }
      
      if (characteristics.latencyRequirementSec < 30) {
        reasons += s"延迟要求严格 (${characteristics.latencyRequirementSec} 秒)"
        reasons += "  → Flink 低延迟流处理"
      }
    }
    
    reasons.toList
  }
}
