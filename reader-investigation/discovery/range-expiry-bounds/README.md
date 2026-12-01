# Range expiration timestamp widths

The optimized isolated benchmark checks wide and narrowed timestamp comparisons across 611 synthetic windows. It also compares exact expiration counts at signed timestamp extremes.

Narrowing all comparisons helped the aligned and fine-step cases and roughly doubled coarse-step time. Keeping the wide comparison for the multi-sample binary search restored coarse performance while reducing aligned-window cost by about 0.4 µs per 611 windows in this probe. Neither variant is in the current server candidate.
