# Planned combined nightly validation

The benchmark build is pinned to the code and tree in
`scan-fast-path-server-build.pin`. The control is `99c87e8`.
The candidate compares each consecutive arm on identical query definitions and
checks the 12 exact output digests before recording timings.

| Arm | Binary | Files | Typed scan | Scalar put merge |
|---|---|---|---|---|
| baseline | `99c87e8` | Original | Off | Off |
| varint | Candidate | Original | Off | Off |
| typed | Candidate | Original | On | Off |
| typed-scalar | Candidate | Original | On | On |
| rewritten | Candidate | Six dense SSTs rewritten | On | On |

The first delta includes any code layout effects of the candidate build. The
next two use flags within the same binary. Q03 and Q11 profiles and counters
verify activation and separate codec, merge, range and framing CPU. Both query
result caches and the decoded float cache are disabled for all Narthex arms.
