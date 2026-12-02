# Bulk copies for fully populated grid batches

After steady-rate specialization the grid output append still used about
22 CPU ms per Q11 request. This synthetic probe uses the present-row count
the current append path already computes when a buffer needs reservation.
For a completely populated batch it copies the indices and extends the
values directly. The retained indices and values matched at every density.

| Present rows | Current append us/series | Bulk copy us/series |
|---:|---:|---:|
| 100% | 1.65 | 0.80 |
| 95% | 1.59 | 1.77 |
| 25% | 0.88 | 1.00 |

Four alternating trials per arm, 611 points in two batches. This includes
index construction and allocation for both arms, and excludes the PromQL
kernel and the final Arrow output. The probe regressed the sparse cases.
Keep the existing general builder. A follow-up can use the steady kernel's
existing guarantee that every point has a value and avoid scanning or
constructing optional values in the first place.
