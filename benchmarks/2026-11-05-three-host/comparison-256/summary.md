# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| native | hot_point | 3 | 0.00410 | 0.00451 | 217292.85 |
| native | write_1 | 3 | 0.79069 | 1.76827 | 1176.59 |
| native | write_10 | 3 | 1.65079 | 2.57680 | 720.20 |
| native | write_100 | 3 | 1.42728 | 4.49742 | 634.43 |
| native | cold_point | 3 | 0.00769 | 0.01769 | 111239.70 |
| native | cold_range_1000 | 3 | 0.35832 | 0.82061 | 2511.74 |
| one | hot_point | 3 | 0.00428 | 0.00494 | 208899.95 |
| one | write_1 | 3 | 1.06159 | 20.47432 | 505.81 |
| one | write_10 | 3 | 1.22860 | 3.24519 | 697.47 |
| one | write_100 | 3 | 2.13707 | 4.39105 | 318.17 |
| one | cold_point | 3 | 8.82424 | 62.53926 | 88.55 |
| one | cold_range_1000 | 3 | 54.95273 | 145.10152 | 15.87 |
| three | hot_point | 3 | 0.00425 | 0.00659 | 207908.04 |
| three | write_1 | 3 | 2.22064 | 7.34463 | 374.46 |
| three | write_10 | 3 | 2.46464 | 4.97146 | 374.66 |
| three | write_100 | 3 | 3.78515 | 6.12577 | 208.18 |
| three | cold_point | 3 | 10.15967 | 66.84242 | 76.37 |
| three | cold_range_1000 | 3 | 59.88950 | 141.19968 | 15.65 |
