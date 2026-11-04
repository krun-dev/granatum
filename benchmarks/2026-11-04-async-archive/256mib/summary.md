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
| one | hot_point | 3 | 0.00419 | 0.00899 | 198717.40 |
| one | write_1 | 3 | 1.32986 | 8.62503 | 574.96 |
| one | write_10 | 3 | 1.82050 | 3.39692 | 488.66 |
| one | write_100 | 3 | 5.85032 | 11.09561 | 135.89 |
| one | cold_point | 3 | 9.55088 | 67.68235 | 80.20 |
| one | cold_range_1000 | 3 | 58.98034 | 158.75121 | 14.46 |
