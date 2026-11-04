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
| one | hot_point | 1 | 0.00421 | 0.00703 | 207488.06 |
| one | write_1 | 1 | 1.26177 | 15.01309 | 575.71 |
| one | write_10 | 1 | 1.63086 | 16.45101 | 388.05 |
| one | write_100 | 1 | 4.71107 | 5.37732 | 205.31 |
| one | cold_point | 1 | 7.77124 | 70.03101 | 107.06 |
| one | cold_range_1000 | 1 | 56.55150 | 153.20693 | 16.19 |
| one | rotation_stress | 1 | 4.92380 | 29.67157 | 138.22 |
