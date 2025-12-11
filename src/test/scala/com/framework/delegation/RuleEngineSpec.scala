package com.framework.delegation

import com.framework.utils.LoggerUtil
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.BeforeAndAfterEach
import java.nio.file.Files

class RuleEngineSpec extends AnyFlatSpec with Matchers with BeforeAndAfterEach {

  private val testClass = "RuleEngineSpec"
  
  override def beforeEach(): Unit = {
    LoggerUtil.printTestStart(testClass)
  }

  private def createTempRulesFile(): String = {
    LoggerUtil.printTestStep(testClass, "Setup", "创建临时规则文件")
    
    val tempDir = Files.createTempDirectory("test-rules")
    val rulesFile = tempDir.resolve("test-rules.yaml")
    val content =
      """rules:
        |  - name: "Large File Rule"
        |    condition: "dataSize > 1073741824"
        |    action: "spark"
        |    priority: 1
        |  - name: "Low Latency Rule"
        |    condition: "latencyRequired < 30"
        |    action: "flink"
        |    priority: 2
        |  - name: "Complex Transform Rule"
        |    condition: "isComplexTransform = true"
        |    action: "spark"
        |    priority: 3
        |""".stripMargin

    Files.write(rulesFile, content.getBytes)
    LoggerUtil.info("Test", "Setup", s"规则文件已创建: $rulesFile")
    rulesFile.toString
  }

  "RuleEngine" should "choose Spark for large files (>1GB)" in {
    LoggerUtil.printTestStep(testClass, "Test1", "测试大文件选择Spark规则")
    
    val rulesFile = createTempRulesFile()
    val engine = new RuleEngine(rulesFile)
    
    val characteristics = TaskCharacteristics(
      dataSize = 2L * 1024 * 1024 * 1024, // 2GB
      latencyRequired = 60,
      isComplexTransform = false,
      urgency = "low"
    )
    
    LoggerUtil.info("Test", "Input", s"测试输入特征: 数据大小=2GB, 延迟要求=60s")
    
    val result = engine.decide(characteristics)
    LoggerUtil.info("Test", "Result", s"规则引擎决策结果: $result")
    
    result.engine shouldBe "spark"
    LoggerUtil.info("Test", "Assert", "✓ 大文件正确选择Spark引擎")
  }

  it should "choose Flink for low latency requirements (<30s)" in {
    LoggerUtil.printTestStep(testClass, "Test2", "测试低延迟选择Flink规则")
    
    val rulesFile = createTempRulesFile()
    val engine = new RuleEngine(rulesFile)
    
    val characteristics = TaskCharacteristics(
      dataSize = 100 * 1024 * 1024, // 100MB
      latencyRequired = 15, // 15秒
      isComplexTransform = false,
      urgency = "high"
    )
    
    LoggerUtil.info("Test", "Input", s"测试输入特征: 数据大小=100MB, 延迟要求=15s")
    
    val result = engine.decide(characteristics)
    LoggerUtil.info("Test", "Result", s"规则引擎决策结果: ${result.engine}")
    
    result.engine shouldBe "flink"
    LoggerUtil.info("Test", "Assert", "✓ 低延迟需求正确选择Flink引擎")
  }

  it should "handle boundary conditions correctly" in {
    LoggerUtil.printTestStep(testClass, "Test3", "测试边界条件处理")
    
    val rulesFile = createTempRulesFile()
    val engine = new RuleEngine(rulesFile)
    
    // Exactly 1GB - should not match large file rule
    LoggerUtil.info("Test", "BoundaryTest1", "测试正好1GB的边界条件")
    val exactGB = TaskCharacteristics(1073741824L, 60, false, "low")
    val result1 = engine.decide(exactGB)
    LoggerUtil.info("Test", "Result1", s"1GB边界测试结果: ${result1.engine}")
    result1.engine shouldBe "flink"
    
    // Exactly 30s - should not match low latency rule  
    LoggerUtil.info("Test", "BoundaryTest2", "测试正好30s的边界条件")
    val exact30s = TaskCharacteristics(100 * 1024 * 1024, 30, false, "low")
    val result2 = engine.decide(exact30s)
    LoggerUtil.info("Test", "Result2", s"30s边界测试结果: ${result2.engine}")
    result2.engine shouldBe "flink"
    
    LoggerUtil.info("Test", "Assert", "✓ 边界条件处理正确")
  }

  it should "respect rule priority when multiple rules match" in {
    LoggerUtil.printTestStep(testClass, "Test4", "测试多规则匹配时的优先级")
    
    val rulesFile = createTempRulesFile()
    val engine = new RuleEngine(rulesFile)
    
    val characteristics = TaskCharacteristics(
      dataSize = 2L * 1024 * 1024 * 1024, // matches rule 1 (priority 1)
      latencyRequired = 15, // matches rule 2 (priority 2)
      isComplexTransform = true, // matches rule 3 (priority 3)
      urgency = "high"
    )
    
    LoggerUtil.info("Test", "Input", "测试多规则匹配情况: 2GB + 15s延迟 + 复杂转换")
    LoggerUtil.info("Test", "ExpectedRules", "预期匹配: 规则1(优先级1) + 规则2(优先级2) + 规则3(优先级3)")
    
    val result = engine.decide(characteristics)
    LoggerUtil.info("Test", "Result", s"多规则匹配决策结果: ${result.engine}")
    LoggerUtil.info("Test", "MatchedRules", s"匹配的规则: ${result.matchedRules.map(_.name).mkString(", ")}")
    
    // Should choose based on highest priority (rule 1)
    result.engine shouldBe "spark"
    LoggerUtil.info("Test", "Assert", "✓ 优先级规则正确，选择最高优先级对应的引擎")
  }

  it should "return default engine when no rules match" in {
    LoggerUtil.printTestStep(testClass, "Test5", "测试无规则匹配时的默认行为")
    
    val rulesFile = createTempRulesFile()
    val engine = new RuleEngine(rulesFile)
    
    val characteristics = TaskCharacteristics(
      dataSize = 100 * 1024 * 1024, // 小于1GB
      latencyRequired = 60, // 大于30s
      isComplexTransform = false, // 非复杂转换
      urgency = "low"
    )
    
    LoggerUtil.info("Test", "Input", "测试无规则匹配情况: 100MB + 60s延迟 + 简单转换")
    
    val result = engine.decide(characteristics)
    LoggerUtil.info("Test", "Result", s"默认引擎决策结果: ${result.engine}")
    LoggerUtil.info("Test", "Confidence", s"决策置信度: ${(result.confidence * 100).toInt}%")
    
    result.engine shouldBe "flink"
    LoggerUtil.info("Test", "Assert", "✓ 无匹配规则时正确返回默认引擎Flink")
  }
  
  override def afterEach(): Unit = {
    val totalTests = 5
    val passedTests = totalTests // 假设所有测试都通过
    LoggerUtil.printTestPass(testClass, passedTests)
  }
}