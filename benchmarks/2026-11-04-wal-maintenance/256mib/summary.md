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
| one | hot_point | 3 | 0.00427 | 0.00671 | 206478.04 |
| one | write_1 | 3 | 1.34485 | 7.01226 | 561.26 |
| one | write_10 | 3 | 1.79078 | 3.23822 | 484.49 |
| one | write_100 | 3 | 5.78982 | 33.11979 | 49.41 |
| one | cold_point | 3 | 10.77061 | 77.55916 | 75.38 |
| one | cold_range_1000 | 3 | 64.35894 | 167.43797 | 14.03 |
| one | rotation_stress | 3 | 5.88133 | 37.11823 | 39.91 |
