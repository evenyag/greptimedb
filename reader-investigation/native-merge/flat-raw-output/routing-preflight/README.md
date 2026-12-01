# Raw output server routing preflight

Nightly GreptimeDB at `6a92a9c` read the same constant-sequence fixture in
both arms. Both matched the retained 12-query output digests. Q05 and Q11
still recorded flat-merge work when the raw-output flag was enabled, and
neither emitted the required raw-merge row counter. The test stopped before
timing the 12-query comparison. These files record the binary and the stage
counter deltas used to reject the run.
