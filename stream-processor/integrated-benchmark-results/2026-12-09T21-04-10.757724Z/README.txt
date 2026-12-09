INTEGRATED CHECKPOINT BENCHMARK

Workload:
  1000 deterministic temperature readings
  Three worker JVMs and one source JVM
  TCP communication over localhost
  Shared local checkpoint filesystem

Policies:
  FIXED: checkpoint every 10 events
  ADAPTIVE: initial interval 10
  Minimum interval 5
  Maximum interval 20

Failure scenarios:
  Stable: no injected failures
  Failure: Worker-2 crashes at 173, 427, 811

Trials per scenario: 5
Planned executions: 20

Execution methodology:
  Sequential experiment execution
  Alternating scenario order between trials
  Fresh JVM processes and checkpoint directories
  Identical deterministic input across policies
  Zero intentional source delay

Correctness:
  All three worker states must pass verification
  Final durable checkpoint must pass verification
  Expected crash and replay counts are checked
  Final temperature aggregate is checked

Statistics:
  Arithmetic mean
  Sample standard deviation
  Minimum and maximum
  Error bars represent sample standard deviation,
  not confidence intervals.

Metric definitions:
  Throughput = original events / elapsed seconds
  Elapsed time includes cluster startup and verification
  Checkpoint bytes include worker snapshot files only
  Recovery includes termination, restart and replay
  Recovery and replay durations are zero in stable runs

Limitations:
  Single physical machine
  Controlled process failures at event boundaries
  No coordinator or physical machine failure
  No power-loss durability evaluation
  Synthetic deterministic sensor workload
  JVM startup, logging, filesystem caching and OS
  scheduling may influence measurements
  Five trials provide descriptive statistics only
  Final correctness does not verify external side effects

Files:
  raw_metrics.csv
  summary_statistics.csv
  run_status.csv
  environment.txt
  logs/
  charts/
