# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| one | hot_point | 1 | 0.00419 | 0.00611 | 205704.18 |
| one | write_1 | 1 | 1.21691 | 1.74089 | 779.03 |
| one | write_10 | 1 | 1.59486 | 6.13991 | 428.40 |
| one | write_100 | 1 | 4.60670 | 60.33825 | 130.14 |
| one | cold_point | 1 | 0.09132 | 65.74419 | 205.28 |
| one | cold_range_1000 | 1 | 0.22654 | 42.32353 | 47.00 |
| one | rotation_stress | 1 | 4.80442 | 319.13211 | 22.57 |
