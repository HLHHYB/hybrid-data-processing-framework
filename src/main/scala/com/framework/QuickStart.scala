package com.framework

import com.framework.delegation.{RuleEngine, TaskCharacteristics, WorkloadClassifier}
import com.framework.processing.{SparkProcessor, EngineFactory}
import org.slf4j.{Logger, LoggerFactory}
import java.io.{File, PrintWriter}
import scala.util.{Try, Success, Failure}

/**
 * 快速启动程序 - 仅使用Spark引擎
 */
object QuickStart {
  private val logger: Logger = LoggerFactory.getLogger(this.getClass)
  
  def main(args: Array[String]): Unit = {
    println("=" * 80)
    println("🚀 Hybrid Data Processing Framework - Quick Start (Spark Engine)")
    println("=" * 80)
    
    try {
      // 1. 创建测试数据
      println("\n📝 Step 1: Creating test data...")
      val testFile = createTestData()
      println(s"   ✅ Test data created: $testFile")
      
      // 2. 测试工作负载分类器
      println("\n📊 Step 2: Testing Workload Classifier...")
      val classifier = new WorkloadClassifier()
      val characteristics = classifier.classify(testFile)
      println(s"   - Data size: ${characteristics.getReadableDataSize}")
      println(s"   - Latency requirement: ${characteristics.latencyRequired}s")
      println(s"   - Complex transform: ${characteristics.isComplexTransform}")
      println(s"   - Urgency: ${characteristics.urgency}")
      println("   ✅ Workload classification completed")
      
      // 3. 测试规则引擎
      println("\n🔧 Step 3: Testing Rule Engine...")
      Try {
        val ruleEngine = new RuleEngine("rules.yaml")
        val decision = ruleEngine.decide(characteristics)
        println(s"   - Selected engine: ${decision.engine}")
        println(s"   - Confidence: ${decision.confidence}")
        println(s"   - Reason: ${decision.reason}")
        println("   ✅ Rule engine decision completed")
      } match {
        case Success(_) => 
        case Failure(ex) =>
          println(s"   ⚠️  Rule engine not available, using default (Spark)")
      }
      
      // 4. 测试Spark引擎
      println("\n⚡ Step 4: Testing Spark Engine...")
      val sparkEngine = EngineFactory.create("spark")
      println(s"   - Engine created: ${sparkEngine.getClass.getSimpleName}")
      
      // 提交测试作业
      val jobConfig = Map(
        "format" -> "csv",
        "processing.type" -> "batch"
      )
      val jobId = sparkEngine.submit(testFile, jobConfig)
      println(s"   - Job submitted: $jobId")
      
      // 等待作业完成
      var retries = 30
      var status = sparkEngine.getStatus(jobId)
      while ((status == "RUNNING" || status == "SUBMITTED") && retries > 0) {
        Thread.sleep(1000)
        status = sparkEngine.getStatus(jobId)
        retries -= 1
      }
      
      if (status == "COMPLETED") {
        println(s"   ✅ Job completed successfully: $jobId")
      } else {
        println(s"   ⚠️  Job status: $status")
      }
      
      // 清理
      sparkEngine.stop()
      
      println("\n" + "=" * 80)
      println("✅ Framework Quick Start Completed Successfully!")
      println("=" * 80)
      println("\n💡 Next steps:")
      println("   - Run Kaggle data demo: sbt \"runMain com.framework.KaggleDataDemo datasets/sales_medium.csv\"")
      println("   - Run real data test: sbt \"runMain com.framework.KaggleRealDataDemo\"")
      println("   - Use interactive menu: ./start.sh")
      println("   - Check documentation: STARTUP_GUIDE.md")
      
    } catch {
      case ex: Exception =>
        println(s"\n❌ Quick start failed: ${ex.getMessage}")
        ex.printStackTrace()
        System.exit(1)
    }
  }
  
  /**
   * 创建测试数据文件
   */
  private def createTestData(): String = {
    val file = new File("/tmp/test-sales.csv")
    val writer = new PrintWriter(file)
    
    try {
      writer.println("id,product,quantity,price,date")
      writer.println("1,Laptop,2,1200.50,2024-01-15")
      writer.println("2,Mouse,5,25.99,2024-01-15")
      writer.println("3,Keyboard,3,79.99,2024-01-16")
      writer.println("4,Monitor,1,399.00,2024-01-16")
      writer.println("5,USB Cable,10,8.50,2024-01-17")
    } finally {
      writer.close()
    }
    
    file.getAbsolutePath
  }
}
