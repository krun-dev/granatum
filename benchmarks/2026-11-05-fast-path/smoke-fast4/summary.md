# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| one | hot_point | 1 | 0.00419 | 0.00661 | 203740.26 |
| one | write_1 | 1 | 1.26336 | 2.59760 | 721.27 |
| one | write_10 | 1 | 1.19936 | 1.69606 | 809.20 |
| one | write_100 | 1 | 2.13859 | 2.70388 | 457.67 |
| one | cold_point | 1 | 0.08647 | 50.00543 | 354.77 |
| one | cold_point_compute_restart | 1 | 0.08589 | 0.52987 | 8534.49 |
| one | cold_point_keeper_restart | 1 | 0.12253 | 0.64746 | 7137.90 |
| one | cold_range_1000 | 1 | 0.21443 | 14.95542 | 131.78 |
| one | cold_range_1000_compute_restart | 1 | 0.23307 | 7.78691 | 249.16 |
| one | cold_range_1000_keeper_restart | 1 | 0.22736 | 7.50303 | 258.50 |
| three | hot_point | 1 | 0.00421 | 0.02088 | 186762.64 |
| three | write_1 | 1 | 2.17877 | 2.91345 | 443.88 |
| three | write_10 | 1 | 2.45042 | 2.96704 | 394.24 |
| three | write_100 | 1 | 3.85941 | 4.84242 | 249.60 |
| three | cold_point | 1 | 0.27527 | 7.17718 | 1455.59 |
| three | cold_point_compute_restart | 1 | 0.22841 | 0.76821 | 3788.70 |
| three | cold_point_keeper_restart | 1 | 0.28098 | 0.98400 | 3277.40 |
| three | cold_range_1000 | 1 | 0.24995 | 74.01966 | 26.93 |
| three | cold_range_1000_compute_restart | 1 | 0.32544 | 7.51296 | 254.92 |
| three | cold_range_1000_keeper_restart | 1 | 0.22173 | 9.10136 | 214.37 |
