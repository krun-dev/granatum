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
| one | hot_point | 3 | 0.00423 | 0.00615 | 210032.91 |
| one | write_1 | 3 | 1.28300 | 4.33110 | 609.44 |
| one | write_10 | 3 | 1.71988 | 9.96127 | 281.83 |
| one | write_100 | 3 | 5.56244 | 6.52658 | 177.30 |
| one | cold_point | 3 | 7.67602 | 55.89079 | 109.19 |
| one | cold_range_1000 | 3 | 57.20547 | 134.40263 | 17.14 |
| one | rotation_stress | 3 | 5.75883 | 38.01433 | 65.48 |
