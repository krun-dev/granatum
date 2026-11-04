# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| native | hot_point | 3 | 0.00407 | 0.00664 | 217025.47 |
| native | write_1 | 3 | 0.78423 | 1.45918 | 1210.16 |
| native | write_10 | 3 | 1.66042 | 2.07805 | 718.44 |
| native | write_100 | 3 | 1.39415 | 2.02277 | 694.79 |
| native | cold_point | 3 | 0.00765 | 0.01787 | 111838.36 |
| native | cold_range_1000 | 3 | 0.33994 | 0.84496 | 2630.35 |
| one | hot_point | 3 | 0.00426 | 0.00709 | 205511.09 |
| one | write_1 | 3 | 1.26333 | 6.05226 | 607.56 |
| one | write_10 | 3 | 1.73391 | 3.44817 | 514.62 |
| one | write_100 | 3 | 5.68151 | 10.24968 | 138.78 |
| one | cold_point | 3 | 8.29267 | 71.21868 | 88.55 |
| one | cold_range_1000 | 3 | 58.83939 | 139.43835 | 15.48 |
