# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| one | hot_point | 1 | 0.00422 | 0.01566 | 186904.71 |
| one | write_1 | 1 | 1.36824 | 1.76855 | 702.83 |
| one | write_10 | 1 | 1.73913 | 2.33485 | 557.01 |
| one | write_100 | 1 | 5.83036 | 6.50434 | 168.78 |
| one | cold_point | 1 | 0.14624 | 54.96212 | 226.57 |
| one | cold_range_1000 | 1 | 0.33837 | 98.17009 | 20.30 |
| one | rotation_stress | 1 | 5.85981 | 10.81630 | 146.70 |
