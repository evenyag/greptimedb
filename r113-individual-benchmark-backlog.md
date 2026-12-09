# R113 individual benchmark backlog

Snapshot of verified no-SIMD results as of December 9, 2026, 13:23 CST. Read this alongside the [grouped benchmark results](r113-group-results.md).

**19 of 64 runtime commits** have an individual comparison in the commit audit. The 45 below lack an isolated commit-level result there. Several already have a scoped PR measurement. Twelve of the 19 have standard-suite results and still lack a directly attributed count-suite result.

The raw audit identifies 65 candidates by changed file. [`24abf8d71`](https://github.com/evenyag/greptimedb/commit/24abf8d71dfe3280d22d3b35f25615f2d3d4be76) only adds a test inside a production source file and needs no performance replay. Grouped coverage includes all 96 in-scope history entries. The SSE2 and AVX2 changes stay reverted.

## Commits still missing an individual result

A clean inverse means the source change can be applied to the pinned merged parity tree. The candidate still needs to build and return matching results. For conflicting inverses, an adjacent historical comparison or a targeted switch can isolate the change when its callers allow it.

| Commit | Change | PR | Standalone inverse |
| --- | --- | --- | --- |
| [`4a3f74234`](https://github.com/evenyag/greptimedb/commit/4a3f74234c65e5ffb49aa7d1929016a3cc3cfe56) | decode shuffled floats with clipped byte planes | [#10959](https://github.com/GreptimeTeam/greptimedb/pull/10959) | Conflicts |
| [`76051fb7b`](https://github.com/evenyag/greptimedb/commit/76051fb7b47dd325fa1f82fccb8358f687ec229c) | decompress bounded sample payloads directly | [#10959](https://github.com/GreptimeTeam/greptimedb/pull/10959) | Conflicts |
| [`b3510f2c8`](https://github.com/evenyag/greptimedb/commit/b3510f2c80f35aca91e87f4dfffae803197ca5b6) | reuse initialized sample decode scratch | [#10959](https://github.com/GreptimeTeam/greptimedb/pull/10959) | Conflicts |
| [`4181466fb`](https://github.com/evenyag/greptimedb/commit/4181466fbcd6191848f74d85d318bb31ef9b8e2e) | fold complete PromQL series in their storage regions | [#10966](https://github.com/GreptimeTeam/greptimedb/pull/10966) | Applies |
| [`9f182e3e4`](https://github.com/evenyag/greptimedb/commit/9f182e3e4377055fb29edb18244d0caf273c8aee) | import aggregate placement checks in production | [#10966](https://github.com/GreptimeTeam/greptimedb/pull/10966) | Applies |
| [`d443e902e`](https://github.com/evenyag/greptimedb/commit/d443e902e8fe475094f2eac169063dadee3f7641) | build evaluated grid spans directly | [#10968](https://github.com/GreptimeTeam/greptimedb/pull/10968) | Conflicts |
| [`725950cc7`](https://github.com/evenyag/greptimedb/commit/725950cc7b42eedea22863802917a0344b3d19b1) | share coarse series selection across sample readers | [#10974](https://github.com/GreptimeTeam/greptimedb/pull/10974) | Conflicts |
| [`03ad98bce`](https://github.com/evenyag/greptimedb/commit/03ad98bce3cc9eab9a701c76d135f3e70b66ea29) | transpose shuffled sample floats in groups | [#10975](https://github.com/GreptimeTeam/greptimedb/pull/10975) | Applies |
| [`3b147ce91`](https://github.com/evenyag/greptimedb/commit/3b147ce91fa9451e3c23b9bd357b070d21e19e0c) | reuse packed IPC metadata for key-only discovery | [#10977](https://github.com/GreptimeTeam/greptimedb/pull/10977) | Conflicts |
| [`8a2893ca8`](https://github.com/evenyag/greptimedb/commit/8a2893ca824ea55411eff245a342c76206a3e4b7) | retain IPC metadata identity after directory lookup | [#10977](https://github.com/GreptimeTeam/greptimedb/pull/10977) | Applies |
| [`3668bf6de`](https://github.com/evenyag/greptimedb/commit/3668bf6de9892872d3330a00cfe5a0db1c8b3c9f) | stream exact keys directly for sample discovery | [#10982](https://github.com/GreptimeTeam/greptimedb/pull/10982) | Conflicts |
| [`df810a821`](https://github.com/evenyag/greptimedb/commit/df810a821d1278078fed3b9633daf7e09e8adba0) | account for sorted sample pages in one pass | [#10984](https://github.com/GreptimeTeam/greptimedb/pull/10984) | Conflicts |
| [`11734be57`](https://github.com/evenyag/greptimedb/commit/11734be574ece52512712a3e519019075e886447) | carry regular timestamps through raw merge | [#10985](https://github.com/GreptimeTeam/greptimedb/pull/10985) | Conflicts |
| [`84458d52e`](https://github.com/evenyag/greptimedb/commit/84458d52eb2c21a82800ca545a99b2d4953c26c2) | split the inner aggregate of native query trees | [#10986](https://github.com/GreptimeTeam/greptimedb/pull/10986) | Conflicts |
| [`9df5c25ac`](https://github.com/evenyag/greptimedb/commit/9df5c25ac6d959df1e732552d2859ef8f2106df6) | route nested aggregate state by the outer group | [#10986](https://github.com/GreptimeTeam/greptimedb/pull/10986) | Applies |
| [`36b3d705a`](https://github.com/evenyag/greptimedb/commit/36b3d705a944c746e0cd975442c124e812ea7b1e) | retain compressed sample key metadata within the SST cache | [#10987](https://github.com/GreptimeTeam/greptimedb/pull/10987) | Conflicts |
| [`b1d59e4a5`](https://github.com/evenyag/greptimedb/commit/b1d59e4a58b1c411aa095bce663e8b263eee2a77) | reuse prefetched sample block plans | [#10988](https://github.com/GreptimeTeam/greptimedb/pull/10988) | Conflicts |
| [`9eaf84c9c`](https://github.com/evenyag/greptimedb/commit/9eaf84c9ce545b59053790dee27132fe78bd428e) | match upstream prefetch limit byte type | [#10988](https://github.com/GreptimeTeam/greptimedb/pull/10988) | Conflicts |
| [`3a29521fa`](https://github.com/evenyag/greptimedb/commit/3a29521fa4e109ad6f137b7a0dfff98028f8afec) | export single-field partial sums by grid run | [#10993](https://github.com/GreptimeTeam/greptimedb/pull/10993) | Conflicts |
| [`da9d16e42`](https://github.com/evenyag/greptimedb/commit/da9d16e42f0dd9af708a34e4c0c3ea42f4aaa061) | transpose shuffled sample floats in groups | [#10975](https://github.com/GreptimeTeam/greptimedb/pull/10975) | Applies |
| [`37ffecb31`](https://github.com/evenyag/greptimedb/commit/37ffecb315ed7795e04ff51023954971ff646a2c) | export single-field numeric aggregate states by grid run | [#10993](https://github.com/GreptimeTeam/greptimedb/pull/10993) | Applies |
| [`af32af2fa`](https://github.com/evenyag/greptimedb/commit/af32af2fa5383b93da19209bc984782f1cd6504e) | attach prepared series labels without a per-chunk future | [#10992](https://github.com/GreptimeTeam/greptimedb/pull/10992) | Conflicts |
| [`6764d823c`](https://github.com/evenyag/greptimedb/commit/6764d823c462fb0788a6d73eb66e8deb91eff88a) | cache packed exact keys for Narthex fallback discovery | [#10994](https://github.com/GreptimeTeam/greptimedb/pull/10994) | Conflicts |
| [`6078f381b`](https://github.com/evenyag/greptimedb/commit/6078f381b8fb30a79ea0e09782f871f5612d628f) | batch arithmetic for dense grouped vector matches | [#10998](https://github.com/GreptimeTeam/greptimedb/pull/10998) | Conflicts |
| [`6b22a20a9`](https://github.com/evenyag/greptimedb/commit/6b22a20a95249c91d1301d4f626424bddfcb7987) | cap fragmented vector output growth | [#10998](https://github.com/GreptimeTeam/greptimedb/pull/10998) | Applies |
| [`61a986939`](https://github.com/evenyag/greptimedb/commit/61a986939ba94a5ac01a5b770af6129ee93cbc93) | reuse state for Substrait encodability checks | [#10997](https://github.com/GreptimeTeam/greptimedb/pull/10997) | Applies |
| [`6b11ca727`](https://github.com/evenyag/greptimedb/commit/6b11ca7270213b9c23db22e289a3997dff406651) | retain fallback plans only when fallback is enabled | [#10999](https://github.com/GreptimeTeam/greptimedb/pull/10999) | Applies |
| [`b93f98dc5`](https://github.com/evenyag/greptimedb/commit/b93f98dc5c2f6b77bb201380e6e6a6384a612e94) | reuse distributed plan commutativity checks | [#11000](https://github.com/GreptimeTeam/greptimedb/pull/11000) | Applies |
| [`51067e0c7`](https://github.com/evenyag/greptimedb/commit/51067e0c7204f71ceadae9781a4f43e6b14db832) | resolve resident sample keys synchronously | [#11001](https://github.com/GreptimeTeam/greptimedb/pull/11001) | Conflicts |
| [`8d21c1d85`](https://github.com/evenyag/greptimedb/commit/8d21c1d850082a63aa56e0c8d1a734fe6779b3d1) | skip raw sample sequence decoding outside cross-source ties | [#11003](https://github.com/GreptimeTeam/greptimedb/pull/11003) | Conflicts |
| [`16bd34c1d`](https://github.com/evenyag/greptimedb/commit/16bd34c1d478f100185acc32906b9c908c6f1c5a) | charge retained sequence overlap bounds to the scan pool | [#11003](https://github.com/GreptimeTeam/greptimedb/pull/11003) | Applies |
| [`d37624c38`](https://github.com/evenyag/greptimedb/commit/d37624c384371ea678d6a73efdbe4a89db80026b) | prune unindexed sample leaves by table span | [#11002](https://github.com/GreptimeTeam/greptimedb/pull/11002) | Conflicts |
| [`5504c518e`](https://github.com/evenyag/greptimedb/commit/5504c518eef749fad9a9475740fd22d334d3e0f0) | defer compressed Put sequences until merge inputs can tie | [#11003](https://github.com/GreptimeTeam/greptimedb/pull/11003) | Conflicts |
| [`a27305580`](https://github.com/evenyag/greptimedb/commit/a273055803d50804ec598134c2119920a27176a6) | check flat sample keys before resolving sequences | [#11003](https://github.com/GreptimeTeam/greptimedb/pull/11003) | Conflicts |
| [`6b21b001e`](https://github.com/evenyag/greptimedb/commit/6b21b001edc58582ba0900910a6bd18d450dd9de) | prune deferred sequence ties by exact key first | [#11003](https://github.com/GreptimeTeam/greptimedb/pull/11003) | Applies |
| [`d0cb3345a`](https://github.com/evenyag/greptimedb/commit/d0cb3345a9c8891e15873486251a59da790af2fb) | omit sequence payloads for disjoint typed scans | [#11003](https://github.com/GreptimeTeam/greptimedb/pull/11003) | Conflicts |
| [`70f40014d`](https://github.com/evenyag/greptimedb/commit/70f40014d1a40d439cc88424b945dc2523838f9d) | read deferred sequence bytes from upstream buffer map | [#11003](https://github.com/GreptimeTeam/greptimedb/pull/11003) | Conflicts |
| [`b40ae3252`](https://github.com/evenyag/greptimedb/commit/b40ae3252d78f79cad048b4931982a12f471585d) | retain positions for batched float grid output as spans | [#10968](https://github.com/GreptimeTeam/greptimedb/pull/10968) | Conflicts |
| [`3ffaf0bbc`](https://github.com/evenyag/greptimedb/commit/3ffaf0bbc250c06f83c74137f4abb51684ae0d8c) | merge dense extrema state one block at a time | [#11011](https://github.com/GreptimeTeam/greptimedb/pull/11011) | Conflicts |
| [`1038c57ce`](https://github.com/evenyag/greptimedb/commit/1038c57ce7e8e243bd7e4e8caa704d39fc51c34a) | validate dense state run ends without overflow | [#11011](https://github.com/GreptimeTeam/greptimedb/pull/11011) | Applies |
| [`ecb0f28a0`](https://github.com/evenyag/greptimedb/commit/ecb0f28a0cc1ace812bc354a99c8690c71b5b865) | keep short extrema rows on the scalar path | [#11011](https://github.com/GreptimeTeam/greptimedb/pull/11011) | Applies |
| [`93c88bb8c`](https://github.com/evenyag/greptimedb/commit/93c88bb8cf58629119493d1ce9b4fa17eec44622) | use sorted series IDs for Narthex sample pruning | [#11013](https://github.com/GreptimeTeam/greptimedb/pull/11013) | Conflicts |
| [`62cfc7578`](https://github.com/evenyag/greptimedb/commit/62cfc7578d467960e308848b7bff02965a2e37d9) | plan sample column projection once per stream | [#11014](https://github.com/GreptimeTeam/greptimedb/pull/11014) | Conflicts |
| [`f5630e1ae`](https://github.com/evenyag/greptimedb/commit/f5630e1aee38a5e1f9cc29f86de11432529f1e72) | reuse dictionary schemas within a scan adapter | [#11024](https://github.com/GreptimeTeam/greptimedb/pull/11024) | Applies |
| [`6f68412e3`](https://github.com/evenyag/greptimedb/commit/6f68412e3d8b64ed655563efa119532ef6f43fda) | reuse planning context and region batch columns | [#11025](https://github.com/GreptimeTeam/greptimedb/pull/11025) | Applies |

The two grouped float-transpose commits `03ad98bce` and `da9d16e42` produce the same inverse tree and can share one exact build.

## Measured commits still missing a directly attributed count result

| Commit | Change | PR | Standard paired replays |
| --- | --- | --- | ---: |
| [`65932f598`](https://github.com/evenyag/greptimedb/commit/65932f598389bdba65551f0f696be4368a6fd115) | inspect staleness only for eligible instant rows | [#11009](https://github.com/GreptimeTeam/greptimedb/pull/11009) | 2 |
| [`3e8b9f9fc`](https://github.com/evenyag/greptimedb/commit/3e8b9f9fc3b9cdd8f97305a65219adf386433570) | reuse single-chunk input for instant selection | [#11009](https://github.com/GreptimeTeam/greptimedb/pull/11009) | 2 |
| [`0432c736f`](https://github.com/evenyag/greptimedb/commit/0432c736fd58711839d222ff15ff2bac207a5952) | evaluate dense instant lookbacks in source milliseconds | [#11009](https://github.com/GreptimeTeam/greptimedb/pull/11009) | 2 |
| [`d417e9a3c`](https://github.com/evenyag/greptimedb/commit/d417e9a3ca0e67113d34685205abb21eedc85ee9) | select verified regular instant batches | [#11009](https://github.com/GreptimeTeam/greptimedb/pull/11009) | 2 |
| [`ab54b81b3`](https://github.com/evenyag/greptimedb/commit/ab54b81b3c28bf82ee203d3cbffee944626e8384) | advance reset cursors across rate windows | [#11012](https://github.com/GreptimeTeam/greptimedb/pull/11012) | 2 |
| [`705b7b0af`](https://github.com/evenyag/greptimedb/commit/705b7b0af9f87caeda0308f05b0f67d613876138) | bound counter reset lookup by cursor advance | [#11012](https://github.com/GreptimeTeam/greptimedb/pull/11012) | 2 |
| [`4fa9f0545`](https://github.com/evenyag/greptimedb/commit/4fa9f054511e773b4f135545d2d973f3f9a25ca4) | reuse extrapolation factors for repeated window shapes | [#11012](https://github.com/GreptimeTeam/greptimedb/pull/11012) | 2 |
| [`815c681df`](https://github.com/evenyag/greptimedb/commit/815c681df3fddbda5d95966c52bc816fbf340764) | dispatch rate batches by reset presence | [#11012](https://github.com/GreptimeTeam/greptimedb/pull/11012) | 2 |
| [`11722caab`](https://github.com/evenyag/greptimedb/commit/11722caabd8dc4021cbfbf99412eda61797dffcc) | reduce copies in series frames and paged reads | [#11020](https://github.com/GreptimeTeam/greptimedb/pull/11020) | 3 |
| [`f93796d1b`](https://github.com/evenyag/greptimedb/commit/f93796d1bfca1780dff484721c991950e2c6c788) | reuse sample read-ahead plans and positional payloads | [#11021](https://github.com/GreptimeTeam/greptimedb/pull/11021) | 2 |
| [`d05fda8fd`](https://github.com/evenyag/greptimedb/commit/d05fda8fd87b3e1d0affc9066db4281b1a21550e) | evaluate and publish contiguous range grid batches | [#11022](https://github.com/GreptimeTeam/greptimedb/pull/11022) | 2 |
| [`5b6dba081`](https://github.com/evenyag/greptimedb/commit/5b6dba0811abf94d2bed25669c0258b6ba6fa8b2) | reduce grouping, routing, and dense join allocations | [#11023](https://github.com/GreptimeTeam/greptimedb/pull/11023) | 2 |

## PR comparisons with work remaining

| PR | Benchmark status |
| --- | --- |
| [#10953](https://github.com/GreptimeTeam/greptimedb/pull/10953) | Shared-base removal pending after the shared control matches both suites. |
| [#10954](https://github.com/GreptimeTeam/greptimedb/pull/10954) | Shared-base removal pending after the shared control matches both suites. |
| [#10957](https://github.com/GreptimeTeam/greptimedb/pull/10957) | Shared-base removal and separate pinned-parity validity-count removal pending. |
| [#10958](https://github.com/GreptimeTeam/greptimedb/pull/10958) | Shared-base removal pending after the shared control matches both suites. |
| [#10960](https://github.com/GreptimeTeam/greptimedb/pull/10960) | Shared-base removal pending after the shared control matches both suites. |
| [#10961](https://github.com/GreptimeTeam/greptimedb/pull/10961) | Shared-base removal pending after the shared control matches both suites. |
| [#10968](https://github.com/GreptimeTeam/greptimedb/pull/10968) | Grid spans have a scoped comparison on both suites with later routing and range-grid batching absent. Finish the earlier grid-span split for attribution in its own context. |
| [#10974](https://github.com/GreptimeTeam/greptimedb/pull/10974) | Coarse series selection has grouped evidence. The adjacent historical build and comparisons are queued. |
| [#10975](https://github.com/GreptimeTeam/greptimedb/pull/10975) | Scalar-decoder switch measured both suites. The exact inverse of the grouped transpose is queued. |
| [#10977](https://github.com/GreptimeTeam/greptimedb/pull/10977) | IPC metadata reuse measured on both suites. The separate metadata-identity fix has no isolated commit result. |
| [#10982](https://github.com/GreptimeTeam/greptimedb/pull/10982) | Exact-key fallback streaming has grouped evidence. Finish the adjacent discovery comparison. |
| [#10984](https://github.com/GreptimeTeam/greptimedb/pull/10984) | Sorted-page accounting has grouped evidence. Finish the scoped build and both replays. |
| [#10985](https://github.com/GreptimeTeam/greptimedb/pull/10985) | Regular timestamps have grouped Linux evidence and an independent Mac A/B. Finish the adjacent Linux comparison to cover the retained fixture. |
| [#10987](https://github.com/GreptimeTeam/greptimedb/pull/10987) | Decoded key-frame cache path measured on both suites. The complete historical PR still shares a range with neighboring changes. |
| [#10988](https://github.com/GreptimeTeam/greptimedb/pull/10988) | Prefetched sample block plans remain grouped. Split the historical dictionary and reader range or isolate the surviving read-ahead path. |
| [#10992](https://github.com/GreptimeTeam/greptimedb/pull/10992) | The prepared-label-future switch measured both suites. The exact guarded removal is queued. |
| [#10993](https://github.com/GreptimeTeam/greptimedb/pull/10993) | The scalar state-export switch measured both suites. The exact `37ffecb31` removal is building. The earlier partial-sum export still needs attribution. |
| [#10998](https://github.com/GreptimeTeam/greptimedb/pull/10998) | Dense vector matching measured on both suites. The separate fragmented-output cap comparison is queued. |
| [#11001](https://github.com/GreptimeTeam/greptimedb/pull/11001) | Resident-key path measured on both suites. The combined guarded candidate still needs the exact removal and two-suite confirmation. |
| [#11002](https://github.com/GreptimeTeam/greptimedb/pull/11002) | Leaf table-span change has grouped evidence. The narrower leaf-path build and the complete historical PR comparison are pending. |
| [#11003](https://github.com/GreptimeTeam/greptimedb/pull/11003) | Removing elision and deferral together was measured on both suites. The separate guarded switches and complete historical comparison are pending. |
| [#11008](https://github.com/GreptimeTeam/greptimedb/pull/11008) | The dependency-conditional Zstd context removal was measured on both suites. The standalone variant with the later reader retained is building. |
| [#11009](https://github.com/GreptimeTeam/greptimedb/pull/11009) | All five instant-selection commits have standard-suite results. Four still lack directly attributed count-suite results. |
| [#11011](https://github.com/GreptimeTeam/greptimedb/pull/11011) | Dense extrema have paired guarded results on both suites. The candidate that also drops the complete-chunk shortcut still needs its second count replay against no-SIMD parity. The individual dense-extrema edits have not all been isolated. |
| [#11012](https://github.com/GreptimeTeam/greptimedb/pull/11012) | All five rate-window commits have standard-suite results. Four still lack directly attributed count-suite results. |
| [#11013](https://github.com/GreptimeTeam/greptimedb/pull/11013) | Sorted series-ID pruning has grouped evidence. Finish the adjacent comparison that isolates it. |
| [#11014](https://github.com/GreptimeTeam/greptimedb/pull/11014) | Stream-level column projection has grouped evidence. Finish the adjacent comparison that isolates it. |
| [#11020](https://github.com/GreptimeTeam/greptimedb/pull/11020) | Paged reads and frame decoding each have both suites measured. The complete earlier frame change lacks a directly attributable count replay. The later empty-label fix is outside those scopes. |
| [#11022](https://github.com/GreptimeTeam/greptimedb/pull/11022) | Contiguous range-grid batching has an individual standard result. A directly attributable count replay is still missing. |
| [#11024](https://github.com/GreptimeTeam/greptimedb/pull/11024) | Dictionary reuse has grouped and independent Mac group evidence. The standalone Linux comparison is queued. |
| [#11025](https://github.com/GreptimeTeam/greptimedb/pull/11025) | Planning-context and dictionary reuse were measured together. Finish the separate planning-context comparison. |

## PR comparisons with both suites measured for the stated scope

| PR | Benchmark status |
| --- | --- |
| [#10959](https://github.com/GreptimeTeam/greptimedb/pull/10959) | Complete historical PR measured on both suites. Its three source commits are listed separately above. |
| [#10966](https://github.com/GreptimeTeam/greptimedb/pull/10966) | The guarded regional Count and Group path has two replays per suite. Historical source splits are tracked by commit. |
| [#10967](https://github.com/GreptimeTeam/greptimedb/pull/10967) | The sample-varint change has two isolated replays per suite. |
| [#10981](https://github.com/GreptimeTeam/greptimedb/pull/10981) | The historical known-key fallback filter has two paired replays per suite, with dependent callers addressed in the comparison. |
| [#10983](https://github.com/GreptimeTeam/greptimedb/pull/10983) | The in-domain range-bound comparison has two scoped replays per suite with the later cursor probe kept. |
| [#10986](https://github.com/GreptimeTeam/greptimedb/pull/10986) | The guarded nested Count and Group path has two replays per suite. The historical source split is tracked by commit. |
| [#10994](https://github.com/GreptimeTeam/greptimedb/pull/10994) | The parity implementation of the discovery cache has paired results on both suites. |
| [#10997](https://github.com/GreptimeTeam/greptimedb/pull/10997) | The fresh Substrait encoding-state switch has standard and count results. The commit table tracks exact source attribution. |
| [#10999](https://github.com/GreptimeTeam/greptimedb/pull/10999) | The fallback copying switch has paired results on both suites. The commit table tracks exact source attribution. |
| [#11000](https://github.com/GreptimeTeam/greptimedb/pull/11000) | The commutativity recheck switch has paired results on both suites. The commit table tracks exact source attribution. |
| [#11010](https://github.com/GreptimeTeam/greptimedb/pull/11010) | The dense single-field sum change has two isolated replays per suite. |
| [#11021](https://github.com/GreptimeTeam/greptimedb/pull/11021) | The guarded sample reader has two paired replays per suite. The exact historical commit has an isolated standard result. |
| [#11023](https://github.com/GreptimeTeam/greptimedb/pull/11023) | The guarded grouping and routing removal has two paired replays per suite. The exact historical commit has an isolated standard result. |

## PRs outside the individual runtime benchmark queue

| PR | Benchmark status |
| --- | --- |
| [#10991](https://github.com/GreptimeTeam/greptimedb/pull/10991) | SSE2 sample transpose is excluded from the no-SIMD candidate. |
| [#10996](https://github.com/GreptimeTeam/greptimedb/pull/10996) | AVX2 counter-reset indexing is excluded from the no-SIMD candidate. |
| [#11026](https://github.com/GreptimeTeam/greptimedb/pull/11026) | Test-only change with no runtime benchmark. |
| [#11030](https://github.com/GreptimeTeam/greptimedb/pull/11030) | Consolidation of component PRs. Group results are in the companion report. |

## Final candidate verification

The final combined branch gets two paired replays per suite against original no-SIMD parity. The acceptance limit is +10% warm latency on each suite, with matching responses. Record total warm server CPU alongside latency.
