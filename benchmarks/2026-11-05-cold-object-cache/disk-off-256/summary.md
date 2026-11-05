# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| native | hot_point | 3 | 0.00408 | 0.01020 | 210081.67 |
| native | write_1 | 3 | 0.82041 | 1.41444 | 1177.18 |
| native | write_10 | 3 | 0.89469 | 1.71191 | 1072.20 |
| native | write_100 | 3 | 1.44162 | 2.26637 | 661.66 |
| native | cold_point | 3 | 0.00786 | 0.02136 | 105461.49 |
| native | cold_range_1000 | 3 | 0.47606 | 0.95624 | 1943.87 |
| one | hot_point | 3 | 0.00423 | 0.01002 | 206287.60 |
| one | write_1 | 3 | 1.23707 | 11.11269 | 627.78 |
| one | write_10 | 3 | 1.37512 | 3.54051 | 586.59 |
| one | write_100 | 3 | 2.34633 | 11.12973 | 316.35 |
| one | cold_point | 3 | 9.67665 | 70.84605 | 80.50 |
| one | cold_point_compute_restart | 3 | 10.06017 | 74.90809 | 76.80 |
| one | cold_point_keeper_restart | 3 | 9.69972 | 73.34099 | 79.84 |
| one | cold_range_1000 | 3 | 60.12806 | 158.16430 | 14.07 |
| one | cold_range_1000_compute_restart | 3 | 51.68904 | 132.09615 | 17.14 |
| one | cold_range_1000_keeper_restart | 3 | 53.70444 | 133.43104 | 16.46 |
| three | hot_point | 3 | 0.00425 | 0.01051 | 196683.20 |
| three | write_1 | 3 | 2.35579 | 91.56641 | 175.84 |
| three | write_10 | 3 | 2.62087 | 5.20107 | 354.09 |
| three | write_100 | 3 | 3.99920 | 6.16921 | 200.31 |
| three | cold_point | 3 | 9.28526 | 60.55232 | 82.43 |
| three | cold_point_compute_restart | 3 | 9.32133 | 64.58141 | 81.81 |
| three | cold_point_keeper_restart | 3 | 10.00762 | 59.44957 | 78.21 |
| three | cold_range_1000 | 3 | 59.95870 | 181.58143 | 16.09 |
| three | cold_range_1000_compute_restart | 3 | 60.30103 | 147.01394 | 15.89 |
| three | cold_range_1000_keeper_restart | 3 | 59.55664 | 179.81236 | 14.91 |
