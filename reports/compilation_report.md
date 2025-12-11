# Compilation Report

**Generated:** Fri Nov 21 18:17:57 +08 2025
**Status:** SUCCESS
**Compilation Time:** 86 seconds

## Summary
- Status: SUCCESS
- Duration: 86s
- Log File: /Users/hlhhyb/hybrid-data-processing-framework/logs/compilation_20251121_181617.log

## Compilation Output
```
[warn] import scala.util.{Try, Success, Failure}
[warn]                         ^
[warn] /Users/hlhhyb/hybrid-data-processing-framework/src/main/scala/com/framework/processing/ProcessingEngine.scala:4:34: Unused import
[warn] import scala.util.{Try, Success, Failure}
[warn]                                  ^
[warn] /Users/hlhhyb/hybrid-data-processing-framework/src/main/scala/com/framework/processing/SimpleEngineTest.scala:20:11: local val supportedEngines in method testEngineFactory is never used
[warn]       val supportedEngines = EngineFactory.getSupportedEngines
[warn]           ^
[warn] /Users/hlhhyb/hybrid-data-processing-framework/src/main/scala/com/framework/processing/SimpleEngineTest.scala:29:11: local val sparkConfig in method testEngineFactory is never used
[warn]       val sparkConfig = EngineFactory.getDefaultConfig("spark")
[warn]           ^
[warn] /Users/hlhhyb/hybrid-data-processing-framework/src/main/scala/com/framework/processing/SimpleEngineTest.scala:32:11: local val flinkConfig in method testEngineFactory is never used
[warn]       val flinkConfig = EngineFactory.getDefaultConfig("flink")
[warn]           ^
[warn] /Users/hlhhyb/hybrid-data-processing-framework/src/main/scala/com/framework/processing/SparkProcessor.scala:271:15: a type was inferred to be `Any`; this may indicate a programming error.
[warn]             }.recover { case _ => optimizedDf }
[warn]               ^
[warn] 100 warnings found
[info] done compiling
[success] Total time: 75 s (01:15), completed Nov 21, 2025 6:17:56 PM
```

## Warnings and Errors

### Warnings
```
[warn] 100 warnings found
```
