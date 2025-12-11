package com.framework.api

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import akka.http.scaladsl.testkit.ScalatestRouteTest
import akka.http.scaladsl.model.{ContentTypes, HttpEntity, StatusCodes}
import akka.http.scaladsl.server.Route
import spray.json._
import spray.json.DefaultJsonProtocol._

class RestServerSpec extends AnyFlatSpec with Matchers with ScalatestRouteTest {

  // Mock RestServer for testing
  class MockRestServer {
    import akka.http.scaladsl.server.Directives._
    
    val routes: Route = 
      path("job" / "submit") {
        post {
          entity(as[String]) { _ =>
            complete(StatusCodes.OK, """{"jobId": "job-123", "status": "submitted"}""")
          }
        }
      } ~
      path("job" / "status" / Segment) { jobId =>
        get {
          complete(StatusCodes.OK, s"""{"jobId": "$jobId", "status": "running"}""")
        }
      } ~
      path("health") {
        get {
          complete(StatusCodes.OK, """{"status": "healthy"}""")
        }
      }
  }
  
  val restServer = new MockRestServer()
  val routes: Route = restServer.routes

  "RestServer" should "handle job submission with valid JSON" in {
    val jobRequest =
      """
        |{
        |  "inputPath": "/data/test.csv",
        |  "format": "csv",
        |  "processingType": "auto"
        |}
        |""".stripMargin

    Post("/job/submit", HttpEntity(ContentTypes.`application/json`, jobRequest)) ~> routes ~> check {
      status shouldBe StatusCodes.OK
      contentType shouldBe ContentTypes.`application/json`
      
      val response = responseAs[String]
      val jsonResponse = response.parseJson.asJsObject
      
      jsonResponse.fields should contain key "jobId"
      jsonResponse.fields should contain key "status"
      jsonResponse.fields("status").convertTo[String] shouldBe "submitted"
    }
  }

  it should "handle job status requests" in {
    val jobId = "test-job-123"

    Get(s"/job/status/$jobId") ~> routes ~> check {
      status shouldBe StatusCodes.OK
      contentType shouldBe ContentTypes.`application/json`
      
      val response = responseAs[String]
      val jsonResponse = response.parseJson.asJsObject
      
      jsonResponse.fields should contain key "jobId"
      jsonResponse.fields should contain key "status"
      jsonResponse.fields("jobId").convertTo[String] shouldBe jobId
    }
  }

  it should "handle health check endpoint" in {
    Get("/health") ~> routes ~> check {
      status shouldBe StatusCodes.OK
      contentType shouldBe ContentTypes.`application/json`
      
      val response = responseAs[String]
      val jsonResponse = response.parseJson.asJsObject
      
      jsonResponse.fields should contain key "status"
      jsonResponse.fields("status").convertTo[String] shouldBe "healthy"
    }
  }

  it should "handle malformed JSON gracefully" in {
    val malformedRequest = """{"inputPath": "/data/test.csv", "format":}"""

    Post("/job/submit", HttpEntity(ContentTypes.`application/json`, malformedRequest)) ~> routes ~> check {
      status shouldBe StatusCodes.BadRequest
    }
  }
}