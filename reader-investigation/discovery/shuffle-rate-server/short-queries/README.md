# Short queries on the rewritten dense fixture

These profiles use the verified `99c87e8` build and the rewritten fixture.
The latency reference is the existing paired pass, and the CPU runs use 20
additional requests after three warmups. [Stage table](summary.md).

Planning is the largest named CPU category for Q01. Storage is larger for
Q06, Q07, and Q12. Q07 alone has two independent region plans on the same
region, one per operand, as well as its frontend plan. Q06 has one frontend
plan and one region plan. The attached explain and analyze results capture
those boundaries.

The typed storage handoff can target part of the framing time. The separate
per-operand planning cost in Q07 requires a region planning or placement
change to address it.
