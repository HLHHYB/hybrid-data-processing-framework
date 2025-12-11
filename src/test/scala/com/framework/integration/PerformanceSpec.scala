package com.framework.integration

import com.framework.delegation.{RuleEngine, TaskCharacteristics, WorkloadClassifier}
import com.framework.processing.EngineFactory
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}

import java.io.{File, PrintWriter}
import scala.util.Random
import scala.concurrent.ExecutionContext

/**
 * 性能测试套件
 * 验证系统在不同负载下的性能表现，符合论文中的性能评估要求
 */
class PerformanceSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll with BeforeAndAfterEach {

  implicit val ec: ExecutionContext = ExecutionContext.global
  val testDataDir = "/tmp/framework-perf-test"
  
  override def beforeAll(): Unit = {
    val testDir = new File(testDataDir)
    if (!testDir.exists()) {
      testDir.mkdirs()
    }
  }

  override def afterAll(): Unit = {
    val testDir = new File(testDataDir)
    if (testDir.exists() && testDir.listFiles() != null) {
      testDir.listFiles().foreach(_.delete())
      testDir.delete()
    }
  }

  "RuleEngine decision making" should "be fast for all data sizes" in {
    val ruleEngine = new RuleEngine("src/main/resources/rules.yaml")
    val testCases = generateTestCharacteristics(1000)
    
    val startTime = System.nanoTime()
    
    testCases.foreach { characteristics =>
      val decision = ruleEngine.decide(characteristics)
      decision should (be("spark") or be("flink"))
    }
    
    val endTime = System.nanoTime()
    val durationMs = (endTime - startTime) / 1000000
    
    // 决策时间应该小于 100ms（对1000个决策）
    durationMs should be < 100L
    println(s"Rule engine processed 1000 decisions in ${durationMs}ms")
  }

  "WorkloadClassifier" should "classify files efficiently" in {
    // 创建不同大小的测试文件
    val fileSizes = List(1024, 1024 * 1024, 10 * 1024 * 1024) // 1KB, 1MB, 10MB
    val testFiles = fileSizes.zipWithIndex.map { case (size, index) =>
      val file = s"$testDataDir/test_file_$index.csv"
      generateCsvFile(file, size)
      file
    }
    
    val classifier = new WorkloadClassifier()
    val startTime = System.nanoTime()
    
    val results = testFiles.map { file =>
      val characteristics = classifier.classify(file)
      (file, characteristics)
    }
    
    val endTime = System.nanoTime()
    val durationMs = (endTime - startTime) / 1000000
    
    // 分类时间应该合理
    durationMs should be < 1000L // 小于1秒
    
    // 验证分类结果
    results.foreach { case (file, characteristics) =>
      characteristics.dataSize should be > 0L
      characteristics.urgency should not be empty
    }
    
    println(s"Classified ${testFiles.length} files in ${durationMs}ms")
  }

  "Processing engines" should "handle concurrent submissions" in {
    val numConcurrentJobs = 5
    val testFile = s"$testDataDir/concurrent_test.csv"
    generateCsvFile(testFile, 1024 * 1024) // 1MB file
    
    val futures = (1 to numConcurrentJobs).map { i =>
      scala.concurrent.Future {
        val processor = EngineFactory.create("spark")
        val config = Map("format" -> "csv", "jobName" -> s"concurrent-job-$i")
        
        try {
          val startTime = System.nanoTime()
          val jobId = processor.submit(testFile, config)
          val endTime = System.nanoTime()
          
          val submissionTime = (endTime - startTime) / 1000000
          processor.stop()
          
          (jobId, submissionTime)
        } catch {
          case e: Exception =>
            processor.stop()
            throw e
        }
      }(scala.concurrent.ExecutionContext.global)
    }
    
    import scala.concurrent.Await
    import scala.concurrent.duration._
    
    val results = Await.result(scala.concurrent.Future.sequence(futures), 30.seconds)
    
    // 验证所有作业都成功提交
    results.length should be(numConcurrentJobs)
    results.foreach { case (jobId, submissionTime) =>
      jobId should not be empty
      submissionTime should be < 5000L // 提交时间应该小于5秒
    }
    
    val avgSubmissionTime = results.map(_._2).sum / results.length
    println(s"Average job submission time: ${avgSubmissionTime}ms")
  }

  "Memory usage" should "remain stable under load" in {
    val runtime = Runtime.getRuntime
    val initialMemory = runtime.totalMemory() - runtime.freeMemory()
    
    // 创建大量分类任务
    val classifier = new WorkloadClassifier()
    val ruleEngine = new RuleEngine("src/main/resources/rules.yaml")
    
    val testFile = s"$testDataDir/memory_test.csv"
    generateCsvFile(testFile, 1024 * 1024) // 1MB
    
    // 运行1000次分类和决策
    (1 to 1000).foreach { i =>
      val characteristics = classifier.classify(testFile)
      val decision = ruleEngine.decide(characteristics)
      
      // 强制垃圾回收每100次
      if (i % 100 == 0) {
        System.gc()
        Thread.sleep(10)
      }
    }
    
    System.gc()
    Thread.sleep(100)
    
    val finalMemory = runtime.totalMemory() - runtime.freeMemory()
    val memoryIncrease = finalMemory - initialMemory
    val memoryIncreaseMB = memoryIncrease / (1024 * 1024)
    
    // 内存增长应该小于50MB
    memoryIncreaseMB should be < 50L
    println(s"Memory increase after 1000 operations: ${memoryIncreaseMB}MB")
  }

  "Throughput test" should "process multiple files efficiently" in {
    val numFiles = 10
    val testFiles = (1 to numFiles).map { i =>
      val file = s"$testDataDir/throughput_test_$i.csv"
      generateCsvFile(file, 512 * 1024) // 512KB each
      file
    }
    
    val classifier = new WorkloadClassifier()
    val ruleEngine = new RuleEngine("src/main/resources/rules.yaml")
    
    val startTime = System.nanoTime()
    
    val results = testFiles.map { file =>
      val characteristics = classifier.classify(file)
      val decision = ruleEngine.decide(characteristics)
      (file, decision)
    }
    
    val endTime = System.nanoTime()
    val durationMs = (endTime - startTime) / 1000000
    val throughputFilesPerSecond = (numFiles * 1000.0) / durationMs
    
    // 吞吐量应该合理
    throughputFilesPerSecond should be > 10.0 // 至少10文件/秒
    
    // 验证所有文件都被正确处理
    results.length should be(numFiles)
    results.foreach { case (_, decision) =>
      decision should (be("spark") or be("flink"))
    }
    
    println(s"Processed $numFiles files in ${durationMs}ms")
    println(f"Throughput: $throughputFilesPerSecond%.2f files/second")
  }

  // 辅助方法
  private def generateTestCharacteristics(count: Int): List[TaskCharacteristics] = {
    (1 to count).map { _ =>
      TaskCharacteristics(
        dataSize = Random.nextLong().abs % (10L * 1024 * 1024 * 1024), // 0-10GB
        latencyRequired = Random.nextInt(120) + 1, // 1-120 seconds
        isComplexTransform = Random.nextBoolean(),
        urgency = if (Random.nextBoolean()) "high" else "low"
      )
    }.toList
  }

  private def generateCsvFile(filePath: String, targetSizeBytes: Long): Unit = {
    val writer = new PrintWriter(new File(filePath))
    writer.println("id,name,age,city,country")
    
    var currentSize = 0L
    var id = 1
    
    while (currentSize < targetSizeBytes) {
      val line = s"$id,User$id,${Random.nextInt(80) + 18},City$id,Country$id"
      writer.println(line)
      currentSize += line.length + 1
      id += 1
      
      if (id % 1000 == 0) {
        writer.flush()
      }
    }
    
    writer.close()
  }
}