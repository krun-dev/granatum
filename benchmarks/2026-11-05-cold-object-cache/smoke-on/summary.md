# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| one | hot_point | 1 | 0.00422 | 0.01532 | 198137.51 |
| one | write_1 | 1 | 1.27614 | 1.89993 | 762.76 |
| one | write_10 | 1 | 1.27861 | 1.86365 | 757.11 |
| one | write_100 | 1 | 2.30564 | 3.02078 | 420.21 |
| one | cold_point | 1 | 0.14085 | 1.21135 | 5041.38 |
| one | cold_point_compute_restart | 1 | 0.08497 | 0.64273 | 8956.66 |
| one | cold_point_keeper_restart | 1 | 0.08655 | 2.58455 | 4096.22 |
| one | cold_range_1000 | 1 | 0.21957 | 8.23906 | 236.24 |
| one | cold_range_1000_compute_restart | 1 | 0.28124 | 7.35924 | 261.48 |
| one | cold_range_1000_keeper_restart | 1 | 0.24004 | 9.26194 | 210.32 |
| three | hot_point | 1 | 0.00438 | 0.01582 | 161221.15 |
| three | write_1 | 1 | 2.40071 | 3.02541 | 402.01 |
| three | write_10 | 1 | 2.67610 | 3.12679 | 372.14 |
| three | write_100 | 1 | 4.24145 | 6.21321 | 228.54 |
| three | cold_point | 1 | 0.26479 | 1.39531 | 3200.37 |
| three | cold_point_compute_restart | 1 | 0.26280 | 0.93636 | 3578.30 |
| three | cold_point_keeper_restart | 1 | 0.23733 | 2.71955 | 2855.56 |
| three | cold_range_1000 | 1 | 0.21486 | 10.24945 | 190.99 |
| three | cold_range_1000_compute_restart | 1 | 0.29911 | 8.37707 | 230.32 |
| three | cold_range_1000_keeper_restart | 1 | 0.29916 | 10.24054 | 189.61 |
