# Unit Test Report

**Generated:** Fri Nov 21 18:21:38 +08 2025
**Duration:** 900 seconds

## Test Summary

| Metric | Count | Percentage |
|--------|-------|------------|
| Total Tests | 0 | 100% |
| Passed | 0 | 0% |
| Failed | 1 | 100% |

## Test Results
### Failed Tests
```
25/11/21 18:18:56 INFO SparkEnv: Registering OutputCommitCoordinator
25/11/21 18:18:56 WARN SparkContext: Another SparkContext is being constructed (or threw an exception in its constructor). This may indicate an error, since only one SparkContext should be running in this JVM (see SPARK-2243). The other SparkContext was created at:
org.apache.spark.sql.SparkSession$Builder.getOrCreate(SparkSession.scala:1093)
com.framework.processing.SparkProcessor.$anonfun$initialize$1(SparkProcessor.scala:57)
scala.runtime.java8.JFunction0$mcV$sp.apply(JFunction0$mcV$sp.java:23)
--
25/11/21 18:18:56 INFO SparkEnv: Registering OutputCommitCoordinator
25/11/21 18:18:56 WARN SparkContext: Another SparkContext is being constructed (or threw an exception in its constructor). This may indicate an error, since only one SparkContext should be running in this JVM (see SPARK-2243). The other SparkContext was created at:
org.apache.spark.sql.SparkSession$Builder.getOrCreate(SparkSession.scala:1093)
com.framework.processing.SparkProcessor.$anonfun$initialize$1(SparkProcessor.scala:57)
scala.runtime.java8.JFunction0$mcV$sp.apply(JFunction0$mcV$sp.java:23)
--
25/11/21 18:18:56 INFO SparkEnv: Registering OutputCommitCoordinator
25/11/21 18:18:56 WARN SparkContext: Another SparkContext is being constructed (or threw an exception in its constructor). This may indicate an error, since only one SparkContext should be running in this JVM (see SPARK-2243). The other SparkContext was created at:
org.apache.spark.sql.SparkSession$Builder.getOrCreate(SparkSession.scala:1093)
com.framework.processing.SparkProcessor.$anonfun$initialize$1(SparkProcessor.scala:57)
scala.runtime.java8.JFunction0$mcV$sp.apply(JFunction0$mcV$sp.java:23)
--
25/11/21 18:18:57 INFO SparkEnv: Registering OutputCommitCoordinator
25/11/21 18:18:57 WARN SparkContext: Another SparkContext is being constructed (or threw an exception in its constructor). This may indicate an error, since only one SparkContext should be running in this JVM (see SPARK-2243). The other SparkContext was created at:
```
### Test Log Summary
```
[info] Suites: completed 6, aborted 3
[info] Tests: succeeded 23, failed 10, canceled 0, ignored 0, pending 0
[info] *** 3 SUITES ABORTED ***
[info] *** 10 TESTS FAILED ***
[error] Failed tests:
[error] 	com.framework.exchange.KafkaTopicsManagerSpec
[error] 	com.framework.integration.PerformanceSpec
[error] 	com.framework.integration.EndToEndSpec
[error] 	com.framework.ingestion.DataParserSpec
[error] Error during tests:
[error] 	com.framework.benchmark.PerformanceBenchmark
[error] 	com.framework.api.RestServerSpec
[error] 	com.framework.processing.SparkProcessorSpec
[error] (Test / test) sbt.TestsFailedException: Tests unsuccessful
[error] Total time: 209 s (03:29), completed Nov 21, 2025 6:21:38 PM
```
