# Hybrid Data Processing Framework - API Documentation

## Overview

The Hybrid Data Processing Framework provides a RESTful API for submitting and managing data processing jobs. The API automatically selects the optimal processing engine (Apache Spark or Apache Flink) based on workload characteristics and system conditions.

**Base URL**: `http://localhost:8080`

**API Version**: v1

**Content Type**: `application/json`

## Authentication

Currently, the API does not require authentication. In production environments, consider implementing:
- API keys
- OAuth 2.0
- JWT tokens

## Endpoints

### 1. Health Check

Check the health status of the framework and its dependencies.

**Endpoint**: `GET /health`

**Description**: Returns the health status of all framework components.

**Request**: No parameters required.

**Response**:
```json
{
  "status": "healthy",
  "timestamp": "2024-01-15T10:30:00Z",
  "services": {
    "kafka": "connected",
    "hdfs": "connected",
    "spark": "ready",
    "flink": "ready"
  },
  "version": "1.0.0"
}
```

### 2. Submit Processing Job

Submit a new data processing job to the framework.

**Endpoint**: `POST /job/submit`

**Description**: Submits a data processing job with automatic engine selection based on workload characteristics.

**Request Body**:
```json
{
  "inputPath": "string",           
  "format": "string",              
  "processingType": "string",      
  "outputPath": "string",          
  "config": {                      
    "key": "value"
  },
  "metadata": {                    
    "description": "string",
    "tags": ["tag1", "tag2"],
    "priority": "high|medium|low"
  }
}
```

**Response**:
```json
{
  "jobId": "job-20240115-103045-001",
  "engine": "spark",
  "status": "submitted",
  "timestamp": "2024-01-15T10:30:45Z",
  "inputPath": "/data/sales-report.csv",
  "outputPath": "/results/job-20240115-103045-001",
  "estimatedDuration": "300 seconds",
  "characteristics": {
    "dataSize": 2147483648,
    "latencyRequired": 7200,
    "isComplexTransform": true,
    "urgency": "medium"
  },
  "ruleApplied": "Large File Rule"
}
```

### 3. Get Job Status

Retrieve the status and details of a submitted job.

**Endpoint**: `GET /job/status/{jobId}`

**Response**:
```json
{
  "jobId": "job-20240115-103045-001",
  "status": "completed",
  "engine": "spark",
  "progress": 100,
  "startTime": "2024-01-15T10:30:45Z",
  "endTime": "2024-01-15T10:35:22Z",
  "duration": "277 seconds",
  "metrics": {
    "recordsProcessed": 1500000,
    "dataSize": "2.1 GB",
    "processingTime": "277 seconds",
    "throughput": "5411 records/second"
  }
}
```

This API provides comprehensive access to the framework's capabilities with automatic engine selection and detailed monitoring.