package com.framework.ingestion

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class DataParserSpec extends AnyFlatSpec with Matchers {

  "JSONParser" should "parse valid JSON correctly" in {
    val jsonData = """{"name": "Alice", "age": 25, "active": true}"""
    
    val result = JSONParser.parse(jsonData)
    
    result should contain key "name"
    result should contain key "age"
    result should contain key "active"
    
    result("name") shouldBe "Alice"
    result("age") shouldBe 25
    result("active") shouldBe true
  }

  it should "handle empty JSON object" in {
    val emptyJson = "{}"
    
    val result = JSONParser.parse(emptyJson)
    
    result shouldBe empty
  }

  it should "throw exception for malformed JSON" in {
    val malformedJson = """{"name": "Alice", "age":}"""
    
    an[RuntimeException] should be thrownBy JSONParser.parse(malformedJson)
  }

  "CSVParser" should "parse simple CSV correctly" in {
    val csvData = "Alice,25,New York"
    
    val result = CSVParser.parse(csvData)
    
    result should contain key "field_0"
    result should contain key "field_1"
    result should contain key "field_2"
    
    result("field_0") shouldBe "Alice"
    result("field_1") shouldBe "25"
    result("field_2") shouldBe "New York"
  }

  it should "handle CSV with quotes" in {
    val csvData = """"Alice Johnson",25,"New York, NY""""
    
    val result = CSVParser.parse(csvData)
    
    result("field_0") shouldBe "Alice Johnson"
    result("field_1") shouldBe "25"
    result("field_2") shouldBe "New York, NY"
  }

  it should "handle empty CSV line" in {
    val csvData = ""
    
    val result = CSVParser.parse(csvData)
    
    result shouldBe empty
  }

  "All parsers" should "implement DataParser trait" in {
    JSONParser shouldBe a[DataParser]
    CSVParser shouldBe a[DataParser]
    AvroParser shouldBe a[DataParser]
  }
}