# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| one | hot_point | 1 | 0.00425 | 0.01530 | 194796.97 |
| one | write_1 | 1 | 1.24277 | 1.87354 | 737.53 |
| one | write_10 | 1 | 1.61085 | 2.20904 | 606.47 |
| one | write_100 | 1 | 4.46591 | 6.78435 | 216.23 |
| one | cold_point | 1 | 0.08161 | 37.66328 | 296.53 |
| one | cold_range_1000 | 1 | 0.24879 | 49.94495 | 39.84 |
| one | rotation_stress | 1 | 4.58992 | 10.43688 | 186.07 |
