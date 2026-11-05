# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| one | hot_point | 3 | 0.00421 | 0.00609 | 208466.91 |
| one | write_1 | 3 | 1.23186 | 6.22732 | 645.20 |
| one | write_10 | 3 | 1.37857 | 3.13785 | 666.26 |
| one | write_100 | 3 | 2.29311 | 6.91703 | 315.11 |
| one | cold_point | 3 | 0.17535 | 0.93938 | 143.58 |
| one | cold_point_compute_restart | 3 | 0.14946 | 0.39864 | 5202.33 |
| one | cold_point_keeper_restart | 3 | 0.17095 | 1.80885 | 2809.22 |
| one | cold_range_1000 | 3 | 9.09911 | 772.56994 | 5.68 |
| one | cold_range_1000_compute_restart | 3 | 8.64278 | 10.92069 | 117.39 |
| one | cold_range_1000_keeper_restart | 3 | 9.01098 | 27.39455 | 82.23 |
| three | hot_point | 3 | 0.00427 | 0.00873 | 197357.91 |
| three | write_1 | 3 | 2.39033 | 6.68326 | 373.41 |
| three | write_10 | 3 | 2.61144 | 5.14493 | 358.78 |
| three | write_100 | 3 | 4.03688 | 6.15980 | 198.55 |
| three | cold_point | 3 | 0.40878 | 1.58366 | 138.54 |
| three | cold_point_compute_restart | 3 | 0.37157 | 0.94362 | 2187.41 |
| three | cold_point_keeper_restart | 3 | 0.45169 | 3.01836 | 1514.62 |
| three | cold_range_1000 | 3 | 11.23732 | 778.87291 | 5.61 |
| three | cold_range_1000_compute_restart | 3 | 10.90017 | 12.68445 | 93.78 |
| three | cold_range_1000_keeper_restart | 3 | 11.43889 | 29.23755 | 69.49 |
