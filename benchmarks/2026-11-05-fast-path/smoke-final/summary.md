# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| one | hot_point | 1 | 0.00420 | 0.00623 | 205473.82 |
| one | write_1 | 1 | 1.22925 | 2.01557 | 765.58 |
| one | write_10 | 1 | 1.34505 | 1.97132 | 725.36 |
| one | write_100 | 1 | 2.18940 | 2.89659 | 439.52 |
| one | cold_point | 1 | 0.09213 | 39.29876 | 445.83 |
| one | cold_point_compute_restart | 1 | 0.07313 | 0.52007 | 9927.28 |
| one | cold_point_keeper_restart | 1 | 0.12002 | 0.59384 | 8151.13 |
| one | cold_range_1000 | 1 | 0.21060 | 13.36229 | 147.28 |
| one | cold_range_1000_compute_restart | 1 | 0.26390 | 6.50840 | 294.98 |
| one | cold_range_1000_keeper_restart | 1 | 0.22017 | 7.30194 | 265.65 |
| three | hot_point | 1 | 0.00430 | 0.00664 | 197544.13 |
| three | write_1 | 1 | 2.28066 | 3.01329 | 431.42 |
| three | write_10 | 1 | 2.51982 | 3.09889 | 394.38 |
| three | write_100 | 1 | 3.95858 | 5.63351 | 243.09 |
| three | cold_point | 1 | 0.27497 | 12.27655 | 1030.45 |
| three | cold_point_compute_restart | 1 | 0.22217 | 0.82940 | 4215.31 |
| three | cold_point_keeper_restart | 1 | 0.31865 | 1.22738 | 2800.75 |
| three | cold_range_1000 | 1 | 0.21618 | 11.00717 | 178.08 |
| three | cold_range_1000_compute_restart | 1 | 0.27528 | 8.19584 | 235.89 |
| three | cold_range_1000_keeper_restart | 1 | 0.22293 | 9.12568 | 213.78 |
