# CPU use on the same warm queries

One serial request at a time, 20 requests after three warmups per query and engine. Cgroup CPU time includes all worker threads and background activity in each server, but excludes the benchmark client. Average cores is CPU time divided by elapsed wall time. Four logical CPUs were available. Both engines disabled result caching.

| Query | VM wall ms | Narthex wall ms | VM CPU ms | Narthex CPU ms | CPU ratio | VM cores | Narthex cores |
|---|---:|---:|---:|---:|---:|---:|---:|
| Q05 | 149.47 | 605.71 | 380.15 | 2067.34 | 5.44× | 2.54 | 3.41 |
| Q06 | 2.80 | 17.36 | 5.00 | 31.49 | 6.30× | 1.78 | 1.81 |
| Q09 | 19.40 | 134.59 | 44.80 | 348.73 | 7.78× | 2.31 | 2.59 |
| Q10 | 66.05 | 321.90 | 200.48 | 1075.40 | 5.36× | 3.04 | 3.34 |
| Q11 | 88.16 | 569.89 | 261.32 | 1945.95 | 7.45× | 2.96 | 3.41 |
