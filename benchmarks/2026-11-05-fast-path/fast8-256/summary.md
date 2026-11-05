# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| one | hot_point | 3 | 0.00424 | 0.00771 | 207595.42 |
| one | write_1 | 3 | 1.20626 | 5.20728 | 660.64 |
| one | write_10 | 3 | 1.35764 | 3.30609 | 666.48 |
| one | write_100 | 3 | 2.31658 | 4.51611 | 311.53 |
| one | cold_point | 3 | 0.17323 | 122.75889 | 163.84 |
| one | cold_point_compute_restart | 3 | 0.14999 | 0.42765 | 5378.78 |
| one | cold_point_keeper_restart | 3 | 0.14222 | 0.47181 | 5476.28 |
| one | cold_range_1000 | 3 | 55.93355 | 170.03889 | 16.17 |
| one | cold_range_1000_compute_restart | 3 | 8.01634 | 9.12529 | 129.55 |
| one | cold_range_1000_keeper_restart | 3 | 7.79421 | 10.02655 | 127.89 |
| three | hot_point | 3 | 0.00424 | 0.00857 | 207015.42 |
| three | write_1 | 3 | 2.34401 | 7.93412 | 357.85 |
| three | write_10 | 3 | 2.59020 | 3.81404 | 362.17 |
| three | write_100 | 3 | 3.98088 | 6.28956 | 201.06 |
| three | cold_point | 3 | 0.35616 | 121.88457 | 159.07 |
| three | cold_point_compute_restart | 3 | 0.33417 | 0.77603 | 2443.75 |
| three | cold_point_keeper_restart | 3 | 0.35411 | 0.80162 | 2352.57 |
| three | cold_range_1000 | 3 | 53.84591 | 207.38090 | 15.87 |
| three | cold_range_1000_compute_restart | 3 | 9.83927 | 11.20131 | 104.51 |
| three | cold_range_1000_keeper_restart | 3 | 10.04092 | 12.03281 | 101.29 |
