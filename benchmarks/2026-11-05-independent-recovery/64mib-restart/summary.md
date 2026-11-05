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
| one | hot_point | 1 | 0.00425 | 0.00667 | 207764.84 |
| one | write_1 | 1 | 1.19354 | 11.51214 | 607.43 |
| one | write_10 | 1 | 1.50735 | 16.28711 | 454.65 |
| one | write_100 | 1 | 4.36666 | 33.07283 | 200.76 |
| one | cold_point | 1 | 7.37564 | 59.20257 | 111.04 |
| one | cold_range_1000 | 1 | 61.14609 | 136.80590 | 16.44 |
| one | rotation_stress | 1 | 4.66079 | 26.84293 | 158.30 |
