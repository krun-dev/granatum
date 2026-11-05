# Granatum vs native SQLite

Per-repeat medians; latency in ms, writes in transactions/s. See run.json for status and environment.

| Backend | Stage | Repeats | p50 ms | p99 ms | QPS / TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| native | hot_point | 3 | 0.00407 | 0.00479 | 219023.35 |
| native | write_1 | 3 | 0.80126 | 1.68936 | 1050.64 |
| native | write_10 | 3 | 1.66346 | 2.05045 | 613.98 |
| native | write_100 | 3 | 1.37931 | 2.06053 | 680.84 |
| native | cold_point | 3 | 0.00743 | 0.01777 | 118235.65 |
| native | cold_range_1000 | 3 | 0.34160 | 0.89466 | 2613.29 |
| one | hot_point | 1 | 0.00426 | 0.01013 | 203083.72 |
| one | write_1 | 1 | 1.17272 | 13.84888 | 614.28 |
| one | write_10 | 1 | 1.28348 | 3.06058 | 541.62 |
| one | write_100 | 1 | 2.09939 | 4.13852 | 451.13 |
| one | cold_point | 1 | 7.77148 | 66.81857 | 106.74 |
| one | cold_range_1000 | 1 | 60.49940 | 137.52373 | 15.89 |
| one | rotation_stress | 1 | 2.43850 | 22.04483 | 269.43 |
