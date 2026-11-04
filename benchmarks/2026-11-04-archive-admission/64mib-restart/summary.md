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
| one | hot_point | 1 | 0.00422 | 0.00881 | 199901.02 |
| one | write_1 | 1 | 1.28026 | 16.42491 | 565.77 |
| one | write_10 | 1 | 1.75387 | 20.49076 | 379.50 |
| one | write_100 | 1 | 5.65473 | 8.38604 | 172.16 |
| one | cold_point | 1 | 7.96811 | 33.65163 | 103.12 |
| one | cold_range_1000 | 1 | 55.26207 | 127.51471 | 17.65 |
| one | rotation_stress | 1 | 5.85355 | 29.27867 | 126.96 |
