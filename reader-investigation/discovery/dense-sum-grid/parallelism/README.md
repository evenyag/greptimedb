# Two versus four query partitions

The steady-rate nightly ec84aae ran with query parallelism 2 and 4 on
the same four-vCPU host (two cores with SMT). Exact digests matched across
all 12 queries. Q03, Q05, Q10 and Q11 were timed in both run orders, with
20 warm and two first requests for each setting. Four partitions cut the
warm geometric mean by 7.1% relative to two and were faster on all four
queries in both orders. The dense-sum replay keeps four partitions.

The parallelism setting was the only intended difference. Narthex result
and decoded float caches stayed disabled.
