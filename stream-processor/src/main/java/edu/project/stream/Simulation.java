package edu.project.stream;

import java.util.*;

public class Simulation {

    private static final int TOTAL_EVENTS = 1000;
    private static final int WORKER_COUNT = 3;

    private static final int[] FAILURE_EVENTS = {
        173, 427, 811
    };

    private static final int FIXED_INTERVAL = 10;
    private static final int MIN_INTERVAL = 5;
    private static final int MAX_INTERVAL = 20;

    // Explicit simulation cost model.
    // All costs are assumptions, not wall-clock measurements.

    private static final double EVENT_COST_MS = 0.30;
    private static final double CHECKPOINT_COST_MS = 3.0;
    private static final double RESTART_COST_MS = 2.0;

    enum Policy {
        FIXED, ADAPTIVE
    }

    // ==========================================
    // SNAPSHOT
    // ==========================================

    static class Snapshot {

        final int eventId;
        final String temperatureState;

        Snapshot(int eventId, TemperatureState state) {

            this.eventId = eventId;
            this.temperatureState = state.serialize();
        }
    }

    // ==========================================
    // WORKER
    // ==========================================

    static class Worker {

        final String name;

        TemperatureState temperatureState =
                new TemperatureState();

        int lastEventId = 0;

        Worker(String name) {
            this.name = name;
        }

        void process(SensorReading reading) {

            int eventId = reading.eventId();

            // Ignore duplicate events.

            if (eventId <= lastEventId) {
                return;
            }

            // Verify event ordering.

            if (eventId != lastEventId + 1) {

                throw new IllegalStateException(
                        name + " received out-of-order event "
                                + eventId);
            }

            temperatureState.process(reading);

            lastEventId = eventId;
        }

        Snapshot snapshot() {

            return new Snapshot(
                    lastEventId,
                    temperatureState);
        }

        void restore(Snapshot snapshot) {

            temperatureState =
                    TemperatureState.deserialize(
                            snapshot.temperatureState);

            lastEventId = snapshot.eventId;
        }
    }

    // ==========================================
    // EXPERIMENT RESULT
    // ==========================================

    static class Result {

        Policy policy;

        int checkpoints;
        int failures;
        int replayedEvents;
        int finalInterval;

        double checkpointOverheadMs;
        double recoveryTimeMs;
        double processingTimeMs;
        double totalTimeMs;
        double throughput;

        double averageCheckpointMs;
        double averageRecoveryMs;

        boolean correct;
    }

    // ==========================================
    // EXPERIMENT
    // ==========================================

    static class Experiment {

        final Policy policy;

        final List<Worker> workers =
                new ArrayList<>();

        List<Snapshot> latestSnapshots =
                new ArrayList<>();

        int checkpointId = 0;
        int replayedEvents = 0;
        int failures = 0;

        int interval = FIXED_INTERVAL;
        int nextCheckpointAt = FIXED_INTERVAL;
        int checkpointsSinceFailure = 0;

        double checkpointOverheadMs = 0;
        double recoveryTimeMs = 0;
        double processingTimeMs = 0;

        Experiment(Policy policy) {

            this.policy = policy;

            for (int i = 1; i <= WORKER_COUNT; i++) {

                workers.add(
                        new Worker("Worker-" + i));
            }

            // Initial globally consistent state at event 0.

            for (Worker worker : workers) {

                latestSnapshots.add(
                        worker.snapshot());
            }
        }

        // ======================================
        // PROCESS SENSOR EVENT
        // ======================================

        void processEvent(int id) {

            SensorReading reading =
                    SensorDataGenerator.generate(id);

            // All workers process the same ordered event.

            for (Worker worker : workers) {

                worker.process(reading);
            }

            processingTimeMs += EVENT_COST_MS;
        }

        // ======================================
        // GLOBAL CHECKPOINT
        // ======================================

        void checkpoint(int eventId) {

            checkpointId++;

            List<Snapshot> newSnapshots =
                    new ArrayList<>();

            // Every worker snapshots its state
            // at the same logical event boundary.

            for (Worker worker : workers) {

                if (worker.lastEventId != eventId) {

                    throw new IllegalStateException(
                            "Inconsistent checkpoint at event "
                                    + eventId);
                }

                newSnapshots.add(
                        worker.snapshot());
            }

            latestSnapshots = newSnapshots;

            // Temperature aggregation maintains fixed-size
            // logical state, so checkpoint cost is constant
            // in this simulation.

            double cost = CHECKPOINT_COST_MS;

            checkpointOverheadMs += cost;

            System.out.printf(
                    Locale.US,
                    "[%s] Checkpoint %d at event %d "
                            + "| interval=%d "
                            + "| modeled cost=%.2f ms%n",
                    policy,
                    checkpointId,
                    eventId,
                    interval,
                    cost);

            // ----------------------------------
            // ADAPTIVE INTERVAL INCREASE
            // ----------------------------------

            if (policy == Policy.ADAPTIVE) {

                checkpointsSinceFailure++;

                // Reduce checkpoint frequency
                // during stable execution.

                if (checkpointsSinceFailure >= 3) {

                    int previousInterval = interval;

                    interval = Math.min(
                            MAX_INTERVAL,
                            interval + 2);

                    checkpointsSinceFailure = 0;

                    if (previousInterval != interval) {

                        System.out.printf(
                                "[ADAPTIVE] Stable execution: "
                                        + "interval %d -> %d%n",
                                previousInterval,
                                interval);
                    }
                }
            }

            nextCheckpointAt = eventId + interval;
        }

        // ======================================
        // SIMULATE FAILURE AND RECOVERY
        // ======================================

        void simulateFailure(int failedAtEvent) {

            failures++;

            int restoredEvent =
                    latestSnapshots.get(0).eventId;

            int replayCount =
                    failedAtEvent - restoredEvent;

            System.out.println();

            System.out.println(
                    "[" + policy + "] SIMULATED FAILURE "
                            + failures
                            + " at event "
                            + failedAtEvent);

            // Restore all workers from the latest
            // globally consistent checkpoint.

            for (int i = 0; i < WORKER_COUNT; i++) {

                workers.get(i).restore(
                        latestSnapshots.get(i));
            }

            // Modeled process restart cost.

            recoveryTimeMs += RESTART_COST_MS;

            // Replay events lost after rollback.

            for (int id = restoredEvent + 1;
                 id <= failedAtEvent;
                 id++) {

                processEvent(id);

                replayedEvents++;
            }

            // Recovery time includes restart and replay.
            // Replay processing is also tracked separately
            // in processingTimeMs.

            double replayCost =
                    replayCount * EVENT_COST_MS;

            recoveryTimeMs += replayCost;

            System.out.println(
                    "[" + policy + "] Restored event "
                            + restoredEvent
                            + " | Replayed "
                            + replayCount
                            + " events");

            System.out.printf(
                    Locale.US,
                    "[%s] Modeled recovery duration: %.2f ms%n",
                    policy,
                    RESTART_COST_MS + replayCost);

            // ----------------------------------
            // ADAPTIVE INTERVAL DECREASE
            // ----------------------------------

            if (policy == Policy.ADAPTIVE) {

                int previousInterval = interval;

                // More replay indicates that checkpoints
                // should be taken more frequently.

                if (replayCount >= 5) {

                    interval = MIN_INTERVAL;

                } else {

                    interval = Math.max(
                            MIN_INTERVAL,
                            interval - 2);
                }

                checkpointsSinceFailure = 0;

                nextCheckpointAt =
                        failedAtEvent + interval;

                System.out.printf(
                        "[ADAPTIVE] Failure detected: "
                                + "interval %d -> %d%n",
                        previousInterval,
                        interval);
            }

            System.out.println();
        }

        // ======================================
        // CORRECTNESS VERIFICATION
        // ======================================

        boolean validate() {

            TemperatureState expected =
                    new TemperatureState();

            for (int id = 1;
                 id <= TOTAL_EVENTS;
                 id++) {

                expected.process(
                        SensorDataGenerator.generate(id));
            }

            System.out.println();

            System.out.println(
                    "========== EXPECTED SENSOR STATE ==========");

            System.out.println(expected);

            System.out.println();

            System.out.println(
                    "========== FINAL WORKER STATES ==========");

            boolean correct = true;

            for (Worker worker : workers) {

                boolean workerCorrect =
                        worker.lastEventId == TOTAL_EVENTS
                                && worker.temperatureState
                                .serialize()
                                .equals(expected.serialize());

                System.out.printf(
                        "%s | last event=%d "
                                + "| %s | correctness=%s%n",
                        worker.name,
                        worker.lastEventId,
                        worker.temperatureState,
                        workerCorrect ? "PASS" : "FAIL");

                correct &= workerCorrect;
            }

            return correct;
        }

        // ======================================
        // RUN EXPERIMENT
        // ======================================

        Result run() {

            System.out.println();

            System.out.println(
                    "========== " + policy
                            + " CHECKPOINTING ==========");

            for (int id = 1;
                 id <= TOTAL_EVENTS;
                 id++) {

                processEvent(id);

                // Inject failure before any checkpoint
                // scheduled at the same event.

                for (int failure : FAILURE_EVENTS) {

                    if (id == failure) {

                        simulateFailure(id);
                    }
                }

                if (id >= nextCheckpointAt) {

                    checkpoint(id);
                }
            }

            Result result = new Result();

            result.policy = policy;
            result.checkpoints = checkpointId;
            result.failures = failures;
            result.replayedEvents = replayedEvents;
            result.finalInterval = interval;

            result.checkpointOverheadMs =
                    checkpointOverheadMs;

            result.recoveryTimeMs =
                    recoveryTimeMs;

            result.processingTimeMs =
                    processingTimeMs;

            // Replay cost is already included in
            // processingTimeMs. Add only restart overhead
            // to avoid counting replay twice.

            double restartOverhead =
                    failures * RESTART_COST_MS;

            result.totalTimeMs =
                    processingTimeMs
                            + checkpointOverheadMs
                            + restartOverhead;

            result.throughput =
                    TOTAL_EVENTS
                            / (result.totalTimeMs / 1000.0);

            result.averageCheckpointMs =
                    checkpointId == 0
                            ? 0.0
                            : checkpointOverheadMs / checkpointId;

            result.averageRecoveryMs =
                    failures == 0
                            ? 0.0
                            : recoveryTimeMs / failures;

            result.correct = validate();

            if (!result.correct) {

                throw new IllegalStateException(
                        policy + " correctness FAILED");
            }

            return result;
        }
    }

    // ==========================================
    // RESULT COMPARISON
    // ==========================================

    static void printComparison(
            Result fixed,
            Result adaptive) {

        System.out.println();

        System.out.println(
                "==============================================================");

        System.out.println(
                "           SENSOR CHECKPOINT POLICY COMPARISON");

        System.out.println(
                "==============================================================");

        System.out.printf(
                "%-34s %12s %12s%n",
                "Metric",
                "FIXED",
                "ADAPTIVE");

        System.out.println(
                "--------------------------------------------------------------");

        printInt(
                "Completed checkpoints",
                fixed.checkpoints,
                adaptive.checkpoints);

        printInt(
                "Simulated failures",
                fixed.failures,
                adaptive.failures);

        printInt(
                "Replayed events",
                fixed.replayedEvents,
                adaptive.replayedEvents);

        printInt(
                "Final checkpoint interval",
                fixed.finalInterval,
                adaptive.finalInterval);

        printDouble(
                "Processing time (ms)",
                fixed.processingTimeMs,
                adaptive.processingTimeMs);

        printDouble(
                "Checkpoint overhead (ms)",
                fixed.checkpointOverheadMs,
                adaptive.checkpointOverheadMs);

        printDouble(
                "Average checkpoint duration (ms)",
                fixed.averageCheckpointMs,
                adaptive.averageCheckpointMs);

        printDouble(
                "Recovery time (ms)",
                fixed.recoveryTimeMs,
                adaptive.recoveryTimeMs);

        printDouble(
                "Average recovery duration (ms)",
                fixed.averageRecoveryMs,
                adaptive.averageRecoveryMs);

        printDouble(
                "Total modeled time (ms)",
                fixed.totalTimeMs,
                adaptive.totalTimeMs);

        printDouble(
                "Throughput (events/sec)",
                fixed.throughput,
                adaptive.throughput);

        System.out.printf(
                "%-34s %12s %12s%n",
                "Correctness",
                fixed.correct ? "PASS" : "FAIL",
                adaptive.correct ? "PASS" : "FAIL");

        System.out.println(
                "--------------------------------------------------------------");

        double timeImprovement =
                (fixed.totalTimeMs - adaptive.totalTimeMs)
                        / fixed.totalTimeMs * 100.0;

        double throughputImprovement =
                (adaptive.throughput - fixed.throughput)
                        / fixed.throughput * 100.0;

        double checkpointReduction =
                (fixed.checkpoints - adaptive.checkpoints)
                        / (double) fixed.checkpoints * 100.0;

        double overheadReduction =
                (fixed.checkpointOverheadMs
                        - adaptive.checkpointOverheadMs)
                        / fixed.checkpointOverheadMs * 100.0;

        System.out.println();

        System.out.printf(
                Locale.US,
                "Adaptive total-time improvement: %.2f%%%n",
                timeImprovement);

        System.out.printf(
                Locale.US,
                "Adaptive throughput improvement: %.2f%%%n",
                throughputImprovement);

        System.out.printf(
                Locale.US,
                "Checkpoint count reduction: %.2f%%%n",
                checkpointReduction);

        System.out.printf(
                Locale.US,
                "Checkpoint overhead reduction: %.2f%%%n",
                overheadReduction);

        System.out.println(
                "Additional replayed events: "
                        + (adaptive.replayedEvents
                        - fixed.replayedEvents));

        System.out.println();

        if (timeImprovement > 0) {

            System.out.println(
                    "Adaptive checkpointing performed better "
                            + "under this simulated cost model.");

        } else if (timeImprovement < 0) {

            System.out.println(
                    "Fixed checkpointing performed better "
                            + "under this simulated cost model.");

        } else {

            System.out.println(
                    "Both policies had equal modeled total time.");
        }

        System.out.println(
                "All durations are modeled costs, "
                        + "not wall-clock measurements.");
    }

    // ==========================================
    // TABLE HELPERS
    // ==========================================

    static void printInt(
            String metric,
            int fixed,
            int adaptive) {

        System.out.printf(
                "%-34s %12d %12d%n",
                metric,
                fixed,
                adaptive);
    }

    static void printDouble(
            String metric,
            double fixed,
            double adaptive) {

        System.out.printf(
                Locale.US,
                "%-34s %12.2f %12.2f%n",
                metric,
                fixed,
                adaptive);
    }

    // ==========================================
    // MAIN
    // ==========================================

    public static void main(String[] args) {

        System.out.println(
                "SENSOR CHECKPOINT POLICY EXPERIMENT");

        System.out.println(
                "Events: " + TOTAL_EVENTS
                        + " | Workers: " + WORKER_COUNT
                        + " | Sensors: 3");

        System.out.println(
                "Failure events: "
                        + Arrays.toString(FAILURE_EVENTS));

        System.out.println(
                "Fixed interval: " + FIXED_INTERVAL);

        System.out.println(
                "Adaptive interval range: "
                        + MIN_INTERVAL
                        + " to "
                        + MAX_INTERVAL);

        System.out.println();

        System.out.println(
                "========== SIMULATION COST MODEL ==========");

        System.out.println(
                "Event processing cost: "
                        + EVENT_COST_MS + " ms");

        System.out.println(
                "Global checkpoint cost: "
                        + CHECKPOINT_COST_MS + " ms");

        System.out.println(
                "Restart cost: "
                        + RESTART_COST_MS + " ms");

        System.out.println(
                "Costs are modeled assumptions.");

        Result fixed =
                new Experiment(Policy.FIXED).run();

        Result adaptive =
                new Experiment(Policy.ADAPTIVE).run();

        printComparison(fixed, adaptive);
    }
}