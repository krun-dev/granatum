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
| one | hot_point | 3 | 0.00424 | 0.00649 | 209722.06 |
| one | write_1 | 3 | 1.20250 | 8.71644 | 620.20 |
| one | write_10 | 3 | 1.54021 | 3.46093 | 569.11 |
| one | write_100 | 3 | 4.51546 | 6.16699 | 171.48 |
| one | cold_point | 3 | 8.64678 | 63.16629 | 84.24 |
| one | cold_range_1000 | 3 | 56.40813 | 131.77645 | 16.00 |
