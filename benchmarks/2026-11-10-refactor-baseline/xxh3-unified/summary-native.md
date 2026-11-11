# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| native | hot_point | 3 | 0.00436 | 0.00570 | 202248.99 |
| native | write_1 | 3 | 0.79494 | 1.52268 | 1192.99 |
| native | write_10 | 3 | 0.87187 | 1.82970 | 997.23 |
| native | write_100 | 3 | 1.41997 | 2.18286 | 676.01 |
| native | cold_point | 3 | 0.00756 | 0.01835 | 115709.88 |
| native | cold_range_1000 | 3 | 0.45192 | 0.97752 | 2057.57 |
