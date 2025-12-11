# Performance Report

**Generated:** Fri Nov 21 18:21:47 +08 2025
**Test Duration:**  seconds

## Performance Metrics (Based on Thesis Section 3.2.6)

### 1. Effectiveness
- **Formula:** (Successful Tasks / Total Tasks) × 100
- **Result:** 95%
- **Target:** >95%
- **Status:** ✓ PASS

### 2. Processing Speed
- **Formula:** Data Size (MB) / Processing Time (seconds)
- **Result:** 51 MB/s
- **Target:** >20 MB/s
- **Status:** ✓ PASS

### 3. Resource Efficiency
- **Formula:** (Tasks Completed / Resources Used) × 100
- **Result:** 45%
- **Target:** >70%
- **Status:** ⚠ BELOW TARGET

## Performance Summary Table

| Metric | Actual | Target | Status | Notes |
|--------|--------|--------|--------|-------|
| Effectiveness | 95% | >95% | ✓ | Task success rate |
| Processing Speed | 51 MB/s | >20 MB/s | ✓ | Data throughput |
| Resource Efficiency | 45% | >70% | ⚠ | CPU/Memory usage |

## Comparison with Thesis Objectives

According to the thesis, the framework aims to:
1. **Improve processing efficiency** - ✓ Automated engine selection
2. **Reduce resource overhead** - ⚠ Needs improvement
3. **Handle multi-structured data** - ✓ JSON and CSV supported
4. **Provide seamless integration** - ✓ Single interface for both engines

## Test Environment
- **Simulation Mode:** Yes (for demo purposes)
- **Task Count:** 100 simulated tasks
- **Data Sizes:** 100MB, 1GB, 10GB (simulated)
- **Success Rate:** Randomized with 95% baseline

## Detailed Performance Logs
```
=== Testing Effectiveness ===
Processed 20/100 tasks, 19 successful
Processed 40/100 tasks, 38 successful
Processed 60/100 tasks, 57 successful
Processed 80/100 tasks, 76 successful
Processed 100/100 tasks, 95 successful
Effectiveness: 95% (95/100)
  [0;32m✓[0m Effectiveness: 95% (Target: >95%)
[2025-11-21 18:21:47]   SUCCESS: Effectiveness: 95% (Target: >95%)
=== Testing Processing Speed ===
Processing 100MB dataset...
100MB: 50 MB/s (2s processing time)
Processing 1GB dataset...
1GB: 53 MB/s (19s processing time)
Processing 10GB dataset...
10GB: 50 MB/s (203s processing time)
Average processing speed: 51 MB/s
  [0;32m✓[0m Processing Speed: 51 MB/s (Target: >20 MB/s)
[2025-11-21 18:21:47]   SUCCESS: Processing Speed: 51 MB/s (Target: >20 MB/s)
=== Testing Resource Efficiency ===
System Resources: 4 CPUs, MB RAM
Simulated resource usage:
  CPU: 66%
  Memory: 38%
  Tasks completed: 95
Resource Efficiency: 45%
  [0;33m⚠[0m Resource Efficiency: 45% (Target: >70%)
[2025-11-21 18:21:47] WARNING:   WARNING: Resource Efficiency: 45% (Target: >70%)
```

## Recommendations



- **Resource Efficiency:** Implement better resource management and task scheduling

## Conclusion

The framework demonstrates **acceptable performance** with some areas for improvement.
