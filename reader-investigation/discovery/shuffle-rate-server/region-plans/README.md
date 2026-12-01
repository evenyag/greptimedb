# Q03 and Q11 physical plans

Q03's region plan feeds a cooperative SeriesScanExec directly into
FusedSeriesExec, then packs the region result for MergeScanExec. Q11's region
plan feeds the cooperative SeriesScanExec through RawSeriesSourceExec and
SeriesRepartitionExec before publishing Arrow to MergeScanExec.

The first typed handoff experiment covered the latter path. Commit
`89702c2` adds the typed scan feed to FusedSeriesExec so it can also cover
the first path. The production plan captures are from the benchmark binary
before either typed handoff change.

## Release validation

At `89702c2`, all 423 PromQL extension-plan tests passed in the release
profile. The cooperative scan test checked that the typed handoff reuses the
original timestamp buffer. The suite also exercised aggregate-state frame
output and charge handling after the router fix in `ea1fe9a`.

The source is available on [poc/narthex-typed-region-series](https://github.com/evenyag/greptimedb/tree/poc/narthex-typed-region-series).
