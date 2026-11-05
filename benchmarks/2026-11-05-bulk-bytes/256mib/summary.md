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
| one | hot_point | 3 | 0.00435 | 0.00782 | 199202.53 |
| one | write_1 | 3 | 1.21887 | 8.10023 | 640.78 |
| one | write_10 | 3 | 1.50754 | 2.99953 | 596.57 |
| one | write_100 | 3 | 3.63672 | 6.06931 | 196.77 |
| one | cold_point | 3 | 9.81346 | 57.75182 | 78.50 |
| one | cold_range_1000 | 3 | 60.73975 | 171.97843 | 14.46 |
