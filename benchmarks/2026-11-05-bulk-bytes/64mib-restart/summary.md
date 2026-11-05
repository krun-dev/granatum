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
| one | hot_point | 1 | 0.00431 | 0.00935 | 198430.06 |
| one | write_1 | 1 | 1.26737 | 8.67476 | 581.94 |
| one | write_10 | 1 | 1.50709 | 16.48715 | 474.21 |
| one | write_100 | 1 | 3.59537 | 8.01855 | 228.41 |
| one | cold_point | 1 | 7.58553 | 56.88095 | 108.43 |
| one | cold_range_1000 | 1 | 60.80954 | 132.97071 | 16.60 |
| one | rotation_stress | 1 | 3.85568 | 20.86236 | 179.33 |
