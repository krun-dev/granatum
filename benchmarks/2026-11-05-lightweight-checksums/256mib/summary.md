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
| one | hot_point | 3 | 0.00423 | 0.01061 | 198185.51 |
| one | write_1 | 3 | 1.15467 | 19.89645 | 545.97 |
| one | write_10 | 3 | 1.33491 | 2.86006 | 652.85 |
| one | write_100 | 3 | 2.31453 | 11.45721 | 306.57 |
| one | cold_point | 3 | 9.93952 | 73.24686 | 76.38 |
| one | cold_range_1000 | 3 | 56.21701 | 174.60199 | 15.81 |
