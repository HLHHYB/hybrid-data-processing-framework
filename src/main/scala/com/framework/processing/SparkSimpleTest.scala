package com.framework.processing

import org.apache.spark.sql.SparkSession
import com.typesafe.scalalogging.LazyLogging
import scala.util.{Try, Success, Failure}

/**
 * Spark简单测试
 * 不依赖UI组件，避免依赖冲突
 */
object SparkSimpleTest extends App with LazyLogging {
  
      // logger.info("=== Spark处理器简单测试 ===")
  
  testSparkBasicFunctionality()
  
  def testSparkBasicFunctionality(): Unit = {
      // logger.info("--- 测试Spark基础功能 ---")
    
    var spark: SparkSession = null
    
    try {
      // 创建简单的Spark会话，禁用UI
      spark = SparkSession.builder()
        .master("local[2]")
        .appName("SparkSimpleTest")
        .config("spark.ui.enabled", "false")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
      
      spark.sparkContext.setLogLevel("ERROR")
      
      // logger.info(s"Spark会话创建成功: ${spark.version}")
      
      // 测试1: 创建简单DataFrame
      // logger.info(">>> 测试1: 创建DataFrame")
      val sparkSession = spark
      import sparkSession.implicits._
      
      val testData = Seq(
        ("张三", 25, "北京"),
        ("李四", 30, "上海"), 
        ("王五", 28, "深圳")
      ).toDF("name", "age", "city")
      
      // logger.info("DataFrame创建成功:")
      testData.show()
      
      // 测试2: 基本统计
      // logger.info(">>> 测试2: 基本统计")
      val count = testData.count()
      // logger.info(s"记录数量: $count")
      
      val avgAge = testData.agg(org.apache.spark.sql.functions.avg("age")).collect()(0).getDouble(0)
      // logger.info(f"平均年龄: $avgAge%.1f")
      
      // 测试3: SQL查询
      // logger.info(">>> 测试3: SQL查询")
      testData.createOrReplaceTempView("users")
      
      val sqlResult = spark.sql("SELECT city, COUNT(*) as count FROM users GROUP BY city")
      // logger.info("SQL查询结果:")
      sqlResult.show()
      
      // 测试4: 数据转换
      // logger.info(">>> 测试4: 数据转换")
      import org.apache.spark.sql.functions._
      
      val transformedData = testData
        .withColumn("age_group", when(col("age") < 30, "young").otherwise("adult"))
        .withColumn("name_length", length(col("name")))
      
      // logger.info("数据转换结果:")
      transformedData.show()
      
      // logger.info("Spark基础功能测试完成")
      
    } catch {
      case e: Exception =>
      // logger.error(s"Spark测试失败: ${e.getMessage}", e)
    } finally {
      if (spark != null) {
        spark.stop()
      // logger.info("Spark会话已关闭")
      }
    }
  }
}