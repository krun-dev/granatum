# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| one | hot_point | 1 | 0.00452 | 0.02920 | 164819.86 |
| one | write_1 | 1 | 1.25432 | 1.78116 | 770.80 |
| one | write_10 | 1 | 1.54999 | 2.22904 | 616.14 |
| one | write_100 | 1 | 3.74078 | 15.62516 | 213.56 |
| one | cold_point | 1 | 0.11855 | 31.80399 | 287.40 |
| one | cold_range_1000 | 1 | 0.29256 | 56.93108 | 34.94 |
| one | rotation_stress | 1 | 4.04326 | 344.54220 | 22.30 |
