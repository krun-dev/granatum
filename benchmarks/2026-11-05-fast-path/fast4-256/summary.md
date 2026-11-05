# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| one | hot_point | 3 | 0.00427 | 0.00860 | 205207.39 |
| one | write_1 | 3 | 1.23481 | 10.06330 | 654.65 |
| one | write_10 | 3 | 1.37179 | 3.49909 | 642.39 |
| one | write_100 | 3 | 2.32329 | 12.36511 | 317.13 |
| one | cold_point | 3 | 0.21801 | 108.07392 | 92.37 |
| one | cold_point_compute_restart | 3 | 0.17231 | 0.44988 | 5243.88 |
| one | cold_point_keeper_restart | 3 | 0.16828 | 0.44565 | 5111.19 |
| one | cold_range_1000 | 3 | 60.32639 | 155.21408 | 15.67 |
| one | cold_range_1000_compute_restart | 3 | 7.93939 | 9.42885 | 126.70 |
| one | cold_range_1000_keeper_restart | 3 | 8.04244 | 9.50537 | 125.65 |
| three | hot_point | 3 | 0.00426 | 0.00907 | 195114.66 |
| three | write_1 | 3 | 2.36621 | 8.14227 | 369.35 |
| three | write_10 | 3 | 2.59204 | 4.39666 | 364.32 |
| three | write_100 | 3 | 3.90777 | 6.16768 | 206.97 |
| three | cold_point | 3 | 0.39543 | 106.43764 | 93.53 |
| three | cold_point_compute_restart | 3 | 0.34045 | 0.74056 | 2431.15 |
| three | cold_point_keeper_restart | 3 | 0.37391 | 0.89743 | 2207.68 |
| three | cold_range_1000 | 3 | 62.31682 | 133.70970 | 15.42 |
| three | cold_range_1000_compute_restart | 3 | 10.19362 | 13.76413 | 98.36 |
| three | cold_range_1000_keeper_restart | 3 | 10.05242 | 15.65303 | 97.31 |
