# Refreshed VictoriaMetrics reference

Two passes replayed the same fixed-prefix Kubernetes range queries through the existing VictoriaMetrics container with `-search.disableCache`. Each pass includes a first request after process startup and 10 measured warm requests per query. The host filesystem cache was retained.

Both passes matched the historical series and point counts on every measured request. The individual warm geometric means were 6.2% and 7.0% higher than the historical reference. Pooling 20 warm samples per query gives a geometric mean 7.0% higher. The paired Narthex replay will report ratios against both references.

A separate cgroup trial measured 20 warm requests per query after three warm-ups. VictoriaMetrics averaged 166.81, 199.63, and 265.42 CPU ms on Q03, Q10, and Q11, respectively. The verified Narthex server at `4547b2a` averaged 304.32, 447.95, and 609.86 CPU ms in its corresponding trials. CPU time aggregates across workers.
