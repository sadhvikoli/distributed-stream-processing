# Fault-Tolerant Distributed Stream Processing with Consistent Snapshots and Adaptive Checkpointing

## Overview

This project explores fault tolerance in distributed stream-processing systems using coordinated checkpoints, consistent snapshots, failure recovery, and adaptive checkpoint scheduling.

The implementation uses Java 21, TCP sockets, and Maven. A synthetic temperature sensor monitoring workload is used to evaluate correctness, throughput, checkpoint overhead, and recovery performance. The project combines a working distributed pipeline with controlled component experiments and simulations.

## Motivation

Frequent checkpoints reduce the amount of work that must be replayed after a failure but introduce processing and storage overhead. Less frequent checkpoints reduce this overhead but may increase recovery work. This project investigates how adaptive checkpoint intervals balance these competing requirements.

## Key Features

- Distributed temperature sensor processing using separate Java processes.
- Coordinated checkpoint barriers and global checkpoint completion.
- Durable checkpoint storage using atomic replacement and checksum validation.
- Controlled worker failure recovery and deterministic event replay.
- Duplicate event suppression and event ordering validation.
- Fixed and adaptive checkpoint scheduling in the integrated pipeline.
- Straggler analysis and adaptive flow control.
- Aligned and unaligned multi-input snapshot experiments.
- Educational experiments on cascading rollback and communication-induced checkpointing.
- Recovery from interrupted checkpoint writes.
- Automated tests and repeated performance benchmarks.

## Technology Stack

Java 21, Apache Maven, TCP sockets, JUnit 5, local filesystem checkpoint storage, CSV metrics, and SVG performance charts.

## Project Status

Stage 16 integrates the temperature sensor workload, durable checkpoint restoration, and adaptive checkpoint scheduling. Five automated tests, 30 component benchmark executions, and 20 integrated benchmark executions passed during the final evaluation.

## System Architecture

```text
                  Checkpoint Coordinator
                       (Port 6060)
                    /    |    |    \
                Source   W1   W2    W3
                   |
                   | DATA / BARRIER
                   v
              +-----------+
              | Worker-1  |
              | Port 5050 |
              +-----------+
                   |
                   v
              +-----------+
              | Worker-2  |
              | Port 5051 |
              +-----------+
                   |
                   v
              +-----------+
              | Worker-3  |
              | Port 5052 |
              +-----------+
```

The coordinator automatically starts the Source and three Workers as separate Java processes and manages processing, checkpoint scheduling, failure injection, and recovery.

### Temperature Sensor Workload

Each reading contains an event ID, sensor ID, temperature in degrees Celsius, and timestamp. The Source generates deterministic synthetic readings from three logical sensors. Each Worker maintains the count, sum, minimum, maximum, number of readings above 40°C, and last processed event ID. Average temperature is derived from the sum and count.

### Main Components

| Component | Responsibility |
|---|---|
| Source | Generates readings and injects checkpoint barriers |
| Worker | Processes readings, maintains state, and saves checkpoints |
| CheckpointCoordinator | Manages process lifecycle, scheduling, and recovery |
| CheckpointStore | Stores, validates, and restores checkpoints |
| SensorReading | Represents a temperature reading |
| SensorDataGenerator | Generates reproducible workloads |
| TemperatureState | Maintains aggregation state |
| IntegratedCheckpointBenchmark | Evaluates fixed and adaptive scheduling |

### Coordinated Checkpoint Protocol

1. The coordinator instructs the Source to process events up to a selected offset.
2. The coordinator waits for the Source and final Worker to confirm progress.
3. The coordinator requests a checkpoint and the Source inserts a barrier.
4. Each Worker saves its local state, forwards the barrier downstream where applicable, and acknowledges completion.
5. The coordinator validates all three snapshots and commits the global checkpoint.
6. Processing resumes from the current offset.

The integrated pipeline drains outstanding events before checkpoint creation. Separate multi-input experiments investigate snapshots containing in-flight channel data.

### Checkpoint Durability

Worker snapshots contain the Worker identity, checkpoint ID, last processed event ID, aggregation state, and checksum. Files are written using temporary files, file synchronization, and atomic replacement. A global checkpoint is committed only after all required Worker snapshots have been validated. Incomplete global checkpoints and corrupted snapshot files are rejected.

### Failure Recovery

1. A controlled Worker failure is injected at a selected event offset.
2. The coordinator identifies the latest committed global checkpoint.
3. The processing components are stopped and restarted from the committed offset.
4. The Source replays events processed after the checkpoint.
5. Normal processing resumes.

Duplicate and older event IDs are ignored, while unexpected gaps are rejected. The final in-memory and durable states of all Workers are checked against the expected aggregation state.

## Adaptive Checkpointing

Fixed checkpointing uses an interval of 10 events. Adaptive checkpointing adjusts its interval using the following heuristic:

| Parameter | Value |
|---|---:|
| Initial interval | 10 events |
| Minimum interval | 5 events |
| Maximum interval | 20 events |
| Successful checkpoints before increase | 3 |
| Interval increase | 2 events |
| High replay threshold | 5 events |

After three successful checkpoints without an intervening failure, the interval increases by two events, up to the maximum. Following a failure, the interval is set to five if at least five events require replay; otherwise it decreases by two, subject to the minimum. A final checkpoint is committed if needed at the end of processing.

## Getting Started

### Prerequisites

- JDK 21
- Apache Maven
- Git
- macOS or Linux

### Build and Test

From the repository root:

```bash
cd stream-processor
mvn clean test
mvn package
```

The final implementation is on the `stage16-integrated-adaptive-checkpointing` branch. If working from another branch, switch to it before building.

### Automated Tests

The five JUnit tests validate duplicate suppression, older event suppression, checkpoint state restoration, rejection of incomplete global checkpoints, and rejection of corrupted checkpoint files.

## Running the Distributed Pipeline

Run all commands below from the `stream-processor` directory after building. Separate terminals are not required because the coordinator starts all processing components automatically.

```bash
java -cp target/classes edu.project.stream.CheckpointCoordinator MODE EVENTS DELAY_MS FAILURE_OFFSETS
```

| Argument | Description |
|---|---|
| MODE | MANUAL, FIXED, or ADAPTIVE |
| EVENTS | Total number of readings |
| DELAY_MS | Delay between readings in milliseconds |
| FAILURE_OFFSETS | Comma-separated event offsets or none |

### Stable Environment

```bash
java -cp target/classes edu.project.stream.CheckpointCoordinator FIXED 1000 0 none
java -cp target/classes edu.project.stream.CheckpointCoordinator ADAPTIVE 1000 0 none
```

### Failure Environment

```bash
java -cp target/classes edu.project.stream.CheckpointCoordinator FIXED 1000 0 173,427,811
java -cp target/classes edu.project.stream.CheckpointCoordinator ADAPTIVE 1000 0 173,427,811
```

### Manual Demonstration

```bash
java -cp target/classes edu.project.stream.CheckpointCoordinator MANUAL 12 0 none
```

Enter these commands interactively:

```text
send 5
checkpoint
send 10
checkpoint
finish
```

### Runtime Output

Each execution reports checkpoint count, injected crashes, replayed events, final interval, checkpoint duration and bytes, restart and replay duration, total recovery duration, execution time, effective throughput, and correctness status.

Runtime checkpoints and logs are stored in unique directories under `integrated-checkpoints/`. Ports 5050, 5051, 5052, and 6060 must be available. Run scenarios sequentially to avoid port conflicts.

## Experimental Evaluation

### Component Experiments

| Experiment | Evaluation focus |
|---|---|
| RecoveryExperiment | Worker failure, restoration, and replay |
| StragglerExperiment | Throughput and latency under worker slowdowns |
| StragglerDetectionExperiment | Adaptive flow control and processing backlog |
| BarrierAlignmentExperiment | Aligned and unaligned snapshot behavior |
| DurableMultiInputRecoveryExperiment | Durable multi-input snapshot recovery |
| CheckpointFailureExperiment | Recovery from interrupted checkpoint writes |

Additional educational experiments explore uncoordinated checkpointing, cascading rollback, and communication-induced checkpointing. The `Simulation` class provides a modeled comparison of checkpoint scheduling policies; its results are separate from measured system performance.

### Reproducing Component Benchmarks

```bash
java -cp target/classes edu.project.stream.Stage13Benchmark 5
```

Use `1` instead of `5` for a shorter validation run. The final repeated component benchmark completed 30 out of 30 experiment executions successfully.

### Integrated Benchmark Methodology

| Scenario | Policy | Injected failure offsets |
|---|---|---|
| Fixed stable | Fixed | None |
| Adaptive stable | Adaptive | None |
| Fixed failure | Fixed | 173, 427, 811 |
| Adaptive failure | Adaptive | 173, 427, 811 |

Each scenario processes 1,000 deterministic readings with zero configured source delay. Five trials per scenario produce 20 executions. Scenarios execute sequentially using fresh Java processes, with alternating scenario order across trials.

```bash
java -cp target/classes edu.project.stream.IntegratedCheckpointBenchmark 5
```

Use `1` for a shorter validation run. All 20 final executions passed, including recovery from all 30 injected Worker crashes.

## Integrated Experimental Results

Timing and throughput values below are means across five trials per scenario.

### Stable Environment

| Metric | Fixed | Adaptive |
|---|---:|---:|
| Throughput (events/sec) | 839.14 | 1104.44 |
| Execution time (ms) | 1214.76 | 907.14 |
| Completed checkpoints | 100 | 55 |
| Total checkpoint duration (ms) | 547.49 | 340.62 |
| Average checkpoint duration (ms) | 5.47 | 6.19 |
| Cumulative Worker checkpoint bytes | 22248 | 12156 |
| Replayed events | 0 | 0 |

Adaptive scheduling achieved approximately 31.6% higher mean throughput, 45% fewer checkpoints, 37.8% lower cumulative checkpoint duration, and 45.4% fewer cumulative Worker checkpoint bytes.

![Throughput comparison](stream-processor/integrated-benchmark-results/2026-12-09T21-04-10.757724Z/charts/01_throughput.svg)

### Failure Environment

| Metric | Fixed | Adaptive |
|---|---:|---:|
| Throughput (events/sec) | 339.92 | 357.59 |
| Execution time (ms) | 2941.91 | 2796.60 |
| Completed checkpoints | 100 | 72 |
| Total checkpoint duration (ms) | 758.70 | 688.46 |
| Average checkpoint duration (ms) | 7.59 | 9.56 |
| Cumulative Worker checkpoint bytes | 22248 | 15987 |
| Total recovery duration (ms) | 1503.51 | 1448.78 |
| Replayed events | 11 | 37 |

Adaptive scheduling achieved approximately 5.2% higher mean throughput, 28% fewer checkpoints, 9.3% lower cumulative checkpoint duration, and 28.1% fewer cumulative Worker checkpoint bytes. However, it replayed 37 events compared with 11 under fixed checkpointing.

![Replayed events](stream-processor/integrated-benchmark-results/2026-12-09T21-04-10.757724Z/charts/07_replayed_events.svg)

### Throughput Variability

| Scenario | Mean ± sample standard deviation (events/sec) |
|---|---:|
| Fixed stable | 839.14 ± 116.96 |
| Adaptive stable | 1104.44 ± 53.43 |
| Fixed failure | 339.92 ± 1.99 |
| Adaptive failure | 357.59 ± 2.66 |

All five measurements per scenario are retained. The higher variability in the fixed-stable scenario should be considered when interpreting the results.

### Correctness Validation

All integrated benchmark executions produced the expected final state:

| Metric | Expected value |
|---|---:|
| Processed readings | 1000 |
| Average temperature | 32.29°C |
| Minimum temperature | 24.50°C |
| Maximum temperature | 45.20°C |
| Readings above 40°C | 166 |

Final in-memory and durable Worker states passed validation.

## Experimental Artifacts

The final repeated benchmark results are preserved in Git:

- [Component benchmark results](stream-processor/sensor-benchmark-results/2026-12-09T20-33-08.465850Z/)
- [Integrated benchmark results](stream-processor/integrated-benchmark-results/2026-12-09T21-04-10.757724Z/)

| Artifact | Count |
|---|---:|
| Component benchmark executions | 30 |
| Integrated benchmark executions | 20 |
| Execution logs | 50 |
| Raw metric samples | 1145 |
| Statistical summary groups | 229 |
| SVG performance graphs | 24 |

Each benchmark directory includes raw measurements, summary statistics, execution status, environment information, logs, and experiment documentation. New benchmark executions generate separate result directories.

## Measurement Limitations

- All processes execute on a single physical machine using localhost TCP communication.
- Sensor readings are synthetic and deterministic.
- Integrated failures are injected at selected event boundaries, and outstanding events are drained before checkpointing.
- The adaptive policy is a heuristic, not a mathematically optimal scheduling algorithm.
- Checkpoint byte measurements include Worker snapshots but exclude global metadata and logs. Cumulative bytes do not represent peak storage consumption.
- Timing measurements are affected by JVM startup, operating system scheduling, and filesystem behavior. Integrated throughput includes startup and final verification, but excludes cleanup.
- Lower observed recovery duration cannot be attributed solely to adaptive scheduling.
- Five trials provide descriptive statistics rather than a test of statistical significance.
- Durability experiments evaluate process crashes, not machine failures or power loss.
- Coordinator failures, arbitrary network partitions, and unexpected disconnect recovery are outside the evaluated recovery model.
- Correctness validation covers internal processing state, not exactly-once external side effects. The expected state uses the same workload generator and aggregation implementation.

## Conclusion

The project demonstrates coordinated checkpointing, durable state restoration, and controlled failure recovery in a working distributed stream-processing pipeline. Under the evaluated workloads, adaptive checkpointing reduced checkpoint frequency and cumulative overhead while improving observed throughput. The additional replay work following failures illustrates the trade-off between checkpoint frequency and recovery cost.
