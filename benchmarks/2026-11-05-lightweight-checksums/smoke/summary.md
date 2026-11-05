# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| one | hot_point | 1 | 0.00426 | 0.01739 | 189889.88 |
| one | write_1 | 1 | 1.30926 | 1.63425 | 764.39 |
| one | write_10 | 1 | 1.50638 | 1.89546 | 654.50 |
| one | write_100 | 1 | 2.38847 | 49.00955 | 206.65 |
| one | cold_point | 1 | 0.09929 | 43.95019 | 265.44 |
| one | cold_range_1000 | 1 | 0.31285 | 42.35867 | 46.86 |
| one | rotation_stress | 1 | 2.60904 | 316.80915 | 23.23 |
