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
| one | hot_point | 1 | 0.00418 | 0.00762 | 210555.96 |
| one | write_1 | 1 | 1.34464 | 16.42966 | 542.66 |
| one | write_10 | 1 | 1.79572 | 16.20599 | 373.19 |
| one | write_100 | 1 | 5.71385 | 6.70558 | 173.50 |
| one | cold_point | 1 | 8.29791 | 63.29946 | 95.41 |
| one | cold_range_1000 | 1 | 61.64046 | 106.46566 | 14.71 |
