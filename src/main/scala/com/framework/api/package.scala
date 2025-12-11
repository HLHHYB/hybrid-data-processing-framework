package com.framework

/**
 * Application Interface Layer - 应用接口层
 * 
 * 职责：
 * - 提供统一的应用程序接口（API）
 * - 支持REST API和编程接口
 * - 任务提交和管理接口
 * - 系统监控和状态查询
 * - 配置管理和系统控制
 * - 用户认证和权限管理
 */
package object api {
  
  // API类型
  sealed trait APIType
  case object REST extends APIType
  case object GraphQL extends APIType
  case object gRPC extends APIType
  case object WebSocket extends APIType
  
  // 响应格式
  sealed trait ResponseFormat
  case object JSONResponse extends ResponseFormat
  case object XMLResponse extends ResponseFormat
  case object ProtobufResponse extends ResponseFormat
  
  // HTTP状态
  sealed trait HTTPStatus
  case object Success extends HTTPStatus
  case object BadRequest extends HTTPStatus
  case object Unauthorized extends HTTPStatus
  case object NotFound extends HTTPStatus
  case object InternalServerError extends HTTPStatus
}