# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| one | hot_point | 3 | 0.00427 | 0.00956 | 195349.47 |
| one | write_1 | 3 | 1.17052 | 11.55743 | 637.90 |
| one | write_10 | 3 | 1.35346 | 3.00888 | 652.83 |
| one | write_100 | 3 | 2.27472 | 10.73442 | 313.65 |
| one | cold_point | 3 | 0.18569 | 1.16014 | 142.70 |
| one | cold_point_compute_restart | 3 | 0.21071 | 0.57850 | 4089.81 |
| one | cold_point_keeper_restart | 3 | 0.15674 | 1.89245 | 2681.61 |
| one | cold_range_1000 | 3 | 9.25887 | 783.36911 | 5.60 |
| one | cold_range_1000_compute_restart | 3 | 8.98429 | 11.53567 | 111.14 |
| one | cold_range_1000_keeper_restart | 3 | 9.34915 | 30.19633 | 77.05 |
| three | hot_point | 3 | 0.00426 | 0.00890 | 206859.90 |
| three | write_1 | 3 | 2.33337 | 10.59331 | 372.43 |
| three | write_10 | 3 | 2.61036 | 4.68107 | 354.10 |
| three | write_100 | 3 | 3.90282 | 6.01351 | 201.30 |
| three | cold_point | 3 | 0.37055 | 1.40203 | 137.48 |
| three | cold_point_compute_restart | 3 | 0.41189 | 0.86350 | 2140.65 |
| three | cold_point_keeper_restart | 3 | 0.34759 | 2.32481 | 1692.90 |
| three | cold_range_1000 | 3 | 11.55470 | 783.68418 | 5.57 |
| three | cold_range_1000_compute_restart | 3 | 11.32439 | 12.90498 | 91.65 |
| three | cold_range_1000_keeper_restart | 3 | 11.31764 | 30.90546 | 68.78 |
