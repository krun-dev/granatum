# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| one | hot_point | 1 | 0.00419 | 0.01901 | 197310.66 |
| one | write_1 | 1 | 1.26573 | 3.64667 | 661.98 |
| one | write_10 | 1 | 1.59384 | 2.17959 | 610.77 |
| one | write_100 | 1 | 4.73886 | 5.88300 | 206.82 |
| one | cold_point | 1 | 0.10453 | 77.82557 | 177.69 |
| one | cold_range_1000 | 1 | 0.26586 | 75.59830 | 26.36 |
| one | rotation_stress | 1 | 4.90907 | 12.18126 | 170.74 |
