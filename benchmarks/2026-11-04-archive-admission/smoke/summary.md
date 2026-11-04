# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| one | hot_point | 1 | 0.00419 | 0.00672 | 204259.63 |
| one | write_1 | 1 | 1.30279 | 2.13207 | 728.56 |
| one | write_10 | 1 | 1.65398 | 2.52249 | 566.10 |
| one | write_100 | 1 | 5.85602 | 7.33272 | 164.79 |
| one | cold_point | 1 | 0.09175 | 36.00345 | 268.21 |
| one | cold_range_1000 | 1 | 0.26809 | 60.79996 | 32.75 |
| one | rotation_stress | 1 | 5.71168 | 10.59519 | 152.90 |
