# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| native | hot_point | 3 | 0.00407 | 0.00479 | 219023.35 |
| native | write_1 | 3 | 0.80126 | 1.68936 | 1050.64 |
| native | write_10 | 3 | 1.66346 | 2.05045 | 613.98 |
| native | write_100 | 3 | 1.37931 | 2.06053 | 680.84 |
| native | cold_point | 3 | 0.00743 | 0.01777 | 118235.65 |
| native | cold_range_1000 | 3 | 0.34160 | 0.89466 | 2613.29 |
| one | hot_point | 1 | 0.00427 | 0.00475 | 209348.74 |
| one | write_1 | 1 | 1.22332 | 11.70668 | 579.83 |
| one | write_10 | 1 | 1.54779 | 16.34303 | 389.14 |
| one | write_100 | 1 | 4.40934 | 7.48196 | 216.66 |
| one | cold_point | 1 | 7.32678 | 57.26838 | 115.23 |
| one | cold_range_1000 | 1 | 55.74092 | 80.49815 | 18.25 |
| one | rotation_stress | 1 | 4.67178 | 27.96279 | 151.26 |
