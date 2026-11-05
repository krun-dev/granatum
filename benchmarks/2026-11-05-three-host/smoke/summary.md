# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| native | hot_point | 1 | 0.00405 | 0.01388 | 203325.59 |
| native | write_1 | 1 | 0.82066 | 1.33759 | 1185.55 |
| native | write_10 | 1 | 0.93427 | 1.22392 | 1050.91 |
| native | write_100 | 1 | 1.56845 | 1.78124 | 631.28 |
| native | cold_point | 1 | 0.00555 | 0.02823 | 124732.60 |
| native | cold_range_1000 | 1 | 0.17109 | 1.04601 | 1629.97 |
| one | hot_point | 1 | 0.00423 | 0.00696 | 197132.51 |
| one | write_1 | 1 | 1.09264 | 1.81166 | 841.64 |
| one | write_10 | 1 | 1.25747 | 2.36825 | 747.26 |
| one | write_100 | 1 | 2.33793 | 5.45290 | 393.06 |
| one | cold_point | 1 | 0.08535 | 38.04819 | 264.92 |
| one | cold_range_1000 | 1 | 0.32407 | 40.82206 | 48.60 |
| three | hot_point | 1 | 0.00423 | 0.00634 | 202431.61 |
| three | write_1 | 1 | 2.26042 | 2.84559 | 435.18 |
| three | write_10 | 1 | 2.44948 | 3.25887 | 395.35 |
| three | write_100 | 1 | 3.86563 | 5.77055 | 249.25 |
| three | cold_point | 1 | 0.23954 | 29.56990 | 290.58 |
| three | cold_range_1000 | 1 | 0.25847 | 37.53803 | 52.90 |
