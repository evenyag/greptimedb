# Prefix merge server replay

The same verified nightly build and fully recoded SST fixture were used for all arms. All three arms matched the 12-query reference output exactly. Page/flat and series/prefix ran twice in reversed order. Series/flat is one additional matched replay of the three broad queries. Warm timings are means of 10 requests per order.

| Query | IPC pages + flat merge | IPC series + flat merge | IPC series + prefix merge |
|---|---:|---:|---:|
| Q05 | 350.5 ms | 503.1 ms | 460.7 ms |
| Q10 | 198.8 ms | 352.7 ms | 317.6 ms |
| Q11 | 350.6 ms | 497.7 ms | 451.0 ms |

Per-series input slowed flat merge by 42–77%. Prefix merge recovered 8–10% relative to that input. It still regressed the page-based flat merge by 12.4% across the suite. The per-series path also changes the downstream merge input shape, so the difference includes more than the IPC decoder itself.

In Q05/Q11 the IPC key and output batching metric rose from 1.5/1.7 ms to 4.2/4.3 ms in the per-series flat control, and flat adaptation rose from 34.0/33.4 ms to 49.9/57.6 ms. These accumulated worker timers are not additive with request latency. The results favor keeping the page input and existing merge mechanics while changing the representation at the interface.
