SENSOR REPEATED-RUN BENCHMARK

Each experiment runs in an independent JVM.
Trials execute sequentially on the same machine.

All numerical samples are extracted from
actual experiment output.

raw_metrics.csv:
  Individual trial measurements.

summary_statistics.csv:
  Sample count, mean, sample standard deviation,
  minimum and maximum.

run_status.csv:
  Execution status and top-level runtime.

SVG charts:
  Mean and sample standard deviation.
  Standard deviation is not a confidence interval.
  SD is unavailable for single-trial runs.

P95 and P99 summaries are averages of
per-trial percentiles, not pooled percentiles.

JVM startup, scheduling, filesystem caching,
fixed scenario order and background load
may influence performance measurements.

Snapshot initiation delay is different
from barrier arrival span.

Serialized payload size is different
from durable checkpoint file size.

Flow-control latency excludes waiting
before source submission.

Recovery timing definitions differ
between individual experiments.

Deterministic adaptive checkpointing simulations,
domino-effect models and communication-induced
checkpoint models are excluded from measured
performance benchmarks.

Process-crash recovery is tested.
Power-loss durability is not established.


Requested trials: 5