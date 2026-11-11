# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| native | hot_point | 3 | 0.00432 | 0.00553 | 203856.51 |
| native | write_1 | 3 | 0.80516 | 1.37353 | 1191.85 |
| native | write_10 | 3 | 0.92878 | 1.66619 | 948.88 |
| native | write_100 | 3 | 1.43504 | 2.17448 | 677.09 |
| native | cold_point | 3 | 0.00745 | 0.01751 | 116935.65 |
| native | cold_range_1000 | 3 | 0.37186 | 0.83998 | 2335.81 |
| one | hot_point | 3 | 0.00463 | 0.00918 | 186014.33 |
| one | write_1 | 3 | 1.16708 | 12.57353 | 662.62 |
| one | write_10 | 3 | 1.29323 | 8.57320 | 585.21 |
| one | write_100 | 3 | 2.23346 | 12.14265 | 392.15 |
| one | cold_point | 3 | 7.44959 | 49.39157 | 108.92 |
| one | cold_range_1000 | 3 | 54.34702 | 121.29366 | 18.24 |
| three | hot_point | 3 | 0.00464 | 0.00923 | 187244.67 |
| three | write_1 | 3 | 2.34152 | 8.01755 | 379.00 |
| three | write_10 | 3 | 2.53349 | 5.43774 | 284.31 |
| three | write_100 | 3 | 4.09869 | 111.94642 | 114.48 |
| three | cold_point | 3 | 7.83151 | 51.47840 | 110.32 |
| three | cold_range_1000 | 3 | 50.11139 | 111.91591 | 19.57 |
