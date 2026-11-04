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
| one | hot_point | 3 | 0.00421 | 0.00533 | 210518.04 |
| one | write_1 | 3 | 1.22888 | 8.75362 | 634.69 |
| one | write_10 | 3 | 1.61672 | 3.27493 | 540.81 |
| one | write_100 | 3 | 4.80709 | 6.20870 | 162.89 |
| one | cold_point | 3 | 9.32732 | 68.21004 | 81.31 |
| one | cold_range_1000 | 3 | 57.73998 | 155.98215 | 15.02 |
