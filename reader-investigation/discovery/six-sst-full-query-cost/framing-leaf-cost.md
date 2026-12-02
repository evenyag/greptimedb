# Framing and routing CPU on the original six SSTs

Estimated CPU milliseconds per warm request for nightly 02f8fb7. Each sampled instruction is attributed once. The totals cover the framing and routing stage from the full query breakdown. The native executor and other columns include CPU attributed by stack ancestry.

| Query | Allocator | Labels | Ownership map | Routing and handoff | Frame codec and checks | Native executor | Other | Total |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Q01 | 0.27 | 0.00 | 0.00 | 0.07 | 0.09 | 0.01 | 0.85 | 1.30 |
| Q02 | 5.81 | 3.10 | 1.21 | 1.65 | 3.92 | 4.80 | 13.51 | 34.00 |
| Q03 | 13.81 | 11.29 | 4.48 | 6.25 | 7.47 | 9.80 | 28.83 | 81.93 |
| Q04 | 5.95 | 3.64 | 0.97 | 1.69 | 3.54 | 5.23 | 18.88 | 39.91 |
| Q05 | 21.11 | 15.08 | 1.63 | 10.18 | 8.04 | 6.66 | 48.38 | 111.09 |
| Q06 | 0.55 | 0.05 | 0.01 | 0.19 | 0.19 | 0.16 | 1.72 | 2.88 |
| Q07 | 0.81 | 0.18 | 0.01 | 0.14 | 0.41 | 0.19 | 2.88 | 4.63 |
| Q08 | 0.98 | 0.33 | 0.01 | 0.16 | 0.57 | 0.39 | 3.73 | 6.16 |
| Q09 | 7.24 | 5.19 | 0.72 | 1.59 | 2.93 | 3.60 | 20.09 | 41.35 |
| Q10 | 13.76 | 7.75 | 1.13 | 8.89 | 7.75 | 3.40 | 27.87 | 70.56 |
| Q11 | 21.49 | 15.24 | 1.08 | 10.92 | 10.08 | 6.60 | 34.45 | 99.87 |
| Q12 | 0.43 | 0.08 | 0.01 | 0.03 | 0.21 | 0.12 | 1.91 | 2.80 |
