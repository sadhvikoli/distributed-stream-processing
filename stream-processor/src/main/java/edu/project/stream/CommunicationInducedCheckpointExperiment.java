package edu.project.stream;

import java.util.*;

/**
 * Stage 11: Communication-induced checkpointing
 * using temperature sensor message dependencies.
 *
 * Deterministic epoch-based educational prototype.
 * Not an implementation of HMNR.
 */
public final class CommunicationInducedCheckpointExperiment {

    static final int N = 3;

    static final String[] ROLES = {
        "Sensor ingestion",
        "Temperature aggregation",
        "Alert analysis"
    };

    record Checkpoint(
        int epoch,
        int position,
        String reason
    ) {}

    record Message(
        String id,
        int from,
        int to,
        int sendPos,
        int receivePos,
        int senderEpoch,
        SensorReading reading
    ) {}

    static class Result {
        int voluntary;
        int forced;
        int totalCheckpoints;
        int rollbackSteps;
        int rollbackRounds;
        int affectedProcesses;
        int orphanReceives;
        int replayEvents;
        int retainedEvents;
        int metadataBytes;
        boolean pass;
    }

    static class Run {

        final String mode;

        final int[] positions = new int[N];
        final int[] epochs = new int[N];

        final List<Checkpoint>[] checkpoints;
        final List<Message> messages = new ArrayList<>();

        int forced = 0;
        int voluntary = 0;

        @SuppressWarnings("unchecked")
        Run(String mode) {
            this.mode = mode;
            checkpoints = new List[N];

            for (int p = 0; p < N; p++) {
                checkpoints[p] = new ArrayList<>();
                checkpoints[p].add(
                    new Checkpoint(0, 0, "initial"));
            }
        }

        // ==========================================
        // CHECKPOINT CREATION
        // ==========================================

        void checkpoint(int p, String reason) {

            epochs[p]++;

            checkpoints[p].add(
                new Checkpoint(
                    epochs[p],
                    positions[p],
                    reason));

            if (reason.equals("forced")) {
                forced++;
            } else {
                voluntary++;
            }

            System.out.printf(
                "P%d CHECKPOINT epoch=%d position=%d (%s)%n",
                p + 1,
                epochs[p],
                positions[p],
                reason);
        }

        // ==========================================
        // SENSOR MESSAGE TRANSMISSION
        // ==========================================

        void send(
            String id,
            int from,
            int to,
            SensorReading reading
        ) {

            int sendPosition = ++positions[from];
            int senderEpoch = epochs[from];

            System.out.printf(
                Locale.US,
                "%n%s: P%d -> P%d | Sensor=%s | Temp=%.2f C%n",
                id,
                from + 1,
                to + 1,
                reading.sensorId(),
                reading.temperature());

            if (mode.equals("INDUCED")) {

                System.out.printf(
                    "  Sender epoch=%d | Receiver epoch=%d%n",
                    senderEpoch,
                    epochs[to]);

                // Force checkpoints before receiving
                // a message carrying a newer epoch.

                while (epochs[to] < senderEpoch) {

                    System.out.printf(
                        "  Forced checkpoint required on P%d%n",
                        to + 1);

                    checkpoint(to, "forced");
                }
            }

            int receivePosition = ++positions[to];

            messages.add(
                new Message(
                    id,
                    from,
                    to,
                    sendPosition,
                    receivePosition,
                    senderEpoch,
                    reading));

            System.out.printf(
                "  RECEIVE recorded at P%d position=%d%n",
                to + 1,
                receivePosition);
        }

        // ==========================================
        // IDENTICAL APPLICATION SCENARIO
        // ==========================================

        void scenario() {

            SensorReading reading1 =
                SensorDataGenerator.generate(6);

            SensorReading reading2 =
                SensorDataGenerator.generate(9);

            // Reading 1: 42.3 C

            checkpoint(0, "voluntary");

            send("m1", 0, 1, reading1);

            checkpoint(1, "voluntary");

            send("m2", 1, 2, reading1);

            checkpoint(2, "voluntary");

            send("m3", 2, 0, reading1);

            // Reading 2: 45.2 C

            send("m4", 0, 2, reading2);

            send("m5", 2, 1, reading2);

            checkpoint(0, "voluntary");

            send("m6", 0, 1, reading2);
        }

        // ==========================================
        // CONSISTENCY CHECK
        // ==========================================

        boolean consistent(int[] choice) {

            for (Message m : messages) {

                Checkpoint sender =
                    checkpoints[m.from()]
                        .get(choice[m.from()]);

                Checkpoint receiver =
                    checkpoints[m.to()]
                        .get(choice[m.to()]);

                if (receiver.position() >= m.receivePos()
                    && sender.position() < m.sendPos()) {

                    return false;
                }
            }

            return true;
        }

        String describe(int[] choice) {

            StringJoiner out =
                new StringJoiner(" | ");

            for (int p = 0; p < N; p++) {

                Checkpoint cp =
                    checkpoints[p].get(choice[p]);

                out.add(
                    "P" + (p + 1)
                    + ":e" + cp.epoch()
                    + "@" + cp.position());
            }

            return out.toString();
        }

        // ==========================================
        // RECOVERY LINE SELECTION
        // ==========================================

        int[] recover(int[] latest, Result result) {

            int[] selected = latest.clone();

            Set<Integer> affected = new HashSet<>();
            Set<String> orphanMessages = new HashSet<>();

            while (!consistent(selected)) {

                boolean[] rollback = new boolean[N];

                for (Message m : messages) {

                    Checkpoint sender =
                        checkpoints[m.from()]
                            .get(selected[m.from()]);

                    Checkpoint receiver =
                        checkpoints[m.to()]
                            .get(selected[m.to()]);

                    if (receiver.position() >= m.receivePos()
                        && sender.position() < m.sendPos()) {

                        orphanMessages.add(m.id());

                        System.out.printf(
                            Locale.US,
                            "ORPHAN %s | %.2f C | "
                            + "P%d receive present, "
                            + "P%d send absent%n",
                            m.id(),
                            m.reading().temperature(),
                            m.to() + 1,
                            m.from() + 1);

                        rollback[m.to()] = true;
                    }
                }

                boolean changed = false;

                for (int p = 0; p < N; p++) {

                    if (!rollback[p]) {
                        continue;
                    }

                    if (selected[p] == 0) {
                        throw new AssertionError(
                            "Inconsistent initial state");
                    }

                    Checkpoint before =
                        checkpoints[p].get(selected[p]);

                    selected[p]--;

                    Checkpoint after =
                        checkpoints[p].get(selected[p]);

                    affected.add(p);

                    System.out.printf(
                        "  P%d rollback: e%d@%d -> e%d@%d%n",
                        p + 1,
                        before.epoch(),
                        before.position(),
                        after.epoch(),
                        after.position());

                    changed = true;
                }

                result.rollbackRounds++;

                if (!changed || result.rollbackRounds > 100) {
                    throw new AssertionError(
                        "Recovery failed");
                }
            }

            result.affectedProcesses = affected.size();
            result.orphanReceives = orphanMessages.size();

            return selected;
        }

        // ==========================================
        // RECOVERY EVALUATION
        // ==========================================

        Result evaluate() {

            Result result = new Result();

            int[] latest = new int[N];

            for (int p = 0; p < N; p++) {
                latest[p] = checkpoints[p].size() - 1;
            }

            // The newest checkpoint on P1 is unavailable.

            latest[0]--;

            System.out.println(
                "\nFAULT: newest P1 checkpoint unavailable");

            System.out.println(
                "Initial recovery candidates: "
                + describe(latest));

            int[] selected = recover(latest, result);

            System.out.println(
                "Consistent recovery line: "
                + describe(selected));

            System.out.println(
                "\nPer-process recovery overhead:");

            for (int p = 0; p < N; p++) {

                int retained =
                    checkpoints[p]
                        .get(selected[p])
                        .position();

                int replay = positions[p] - retained;

                result.rollbackSteps +=
                    latest[p] - selected[p];

                result.replayEvents += replay;
                result.retainedEvents += retained;

                System.out.printf(
                    "P%d (%s): final=%d retained=%d replay=%d%n",
                    p + 1,
                    ROLES[p],
                    positions[p],
                    retained,
                    replay);
            }

            result.voluntary = voluntary;
            result.forced = forced;
            result.totalCheckpoints = voluntary + forced;

            // Model one 32-bit integer epoch per message.
            // No epoch metadata is transmitted in the
            // uncoordinated baseline.

            result.metadataBytes =
                mode.equals("INDUCED")
                ? messages.size() * Integer.BYTES
                : 0;

            if (!consistent(selected)) {
                throw new AssertionError(
                    "Inconsistent recovery line");
            }

            if (result.retainedEvents + result.replayEvents
                != messages.size() * 2) {

                throw new AssertionError(
                    "Incorrect trace event accounting");
            }

            if (result.voluntary != 4
                || messages.size() != 6) {

                throw new AssertionError(
                    "Unexpected workload");
            }

            result.pass = true;

            System.out.printf(
                "%nForced checkpoints: %d%n",
                result.forced);

            System.out.printf(
                "Voluntary checkpoints: %d%n",
                result.voluntary);

            System.out.printf(
                "Additional rollback steps: %d%n",
                result.rollbackSteps);

            System.out.printf(
                "Trace events requiring replay: %d%n",
                result.replayEvents);

            System.out.println("CORRECTNESS: PASS");

            return result;
        }
    }

    // ==========================================
    // RESULTS COMPARISON
    // ==========================================

    static void metric(String label, int a, int b) {

        System.out.printf(
            "%-38s %15d %15d%n",
            label, a, b);
    }

    static void compare(Result a, Result b) {

        System.out.println(
            "\n================ CHECKPOINT COMPARISON ================");

        System.out.printf(
            "%-38s %15s %15s%n",
            "Metric",
            "UNCOORDINATED",
            "INDUCED");

        metric(
            "Voluntary checkpoints",
            a.voluntary, b.voluntary);

        metric(
            "Forced checkpoints",
            a.forced, b.forced);

        metric(
            "Total checkpoints (excluding initial)",
            a.totalCheckpoints, b.totalCheckpoints);

        metric(
            "Additional rollback steps",
            a.rollbackSteps, b.rollbackSteps);

        metric(
            "Rollback rounds",
            a.rollbackRounds, b.rollbackRounds);

        metric(
            "Additional affected processes",
            a.affectedProcesses, b.affectedProcesses);

        metric(
            "Distinct orphan receives",
            a.orphanReceives, b.orphanReceives);

        metric(
            "Retained trace events",
            a.retainedEvents, b.retainedEvents);

        metric(
            "Trace events requiring replay",
            a.replayEvents, b.replayEvents);

        metric(
            "Modeled epoch metadata bytes",
            a.metadataBytes, b.metadataBytes);

        System.out.printf(
            "%-38s %15s %15s%n",
            "Correctness",
            a.pass ? "PASS" : "FAIL",
            b.pass ? "PASS" : "FAIL");

        if (a.replayEvents > 0) {

            double reduction =
                100.0 * (a.replayEvents - b.replayEvents)
                / a.replayEvents;

            System.out.printf(
                Locale.US,
                "%nReplay reduction: %.2f%%%n",
                reduction);
        }

        if (a.totalCheckpoints > 0) {

            double overhead =
                100.0
                * (b.totalCheckpoints - a.totalCheckpoints)
                / a.totalCheckpoints;

            System.out.printf(
                Locale.US,
                "Checkpoint count increase: %.2f%%%n",
                overhead);
        }
    }

    // ==========================================
    // MAIN
    // ==========================================

    public static void main(String[] args) {

        System.out.println(
            "STAGE 11: SENSOR COMMUNICATION-INDUCED CHECKPOINTING");

        System.out.println("Processes: 3");
        System.out.println("Application messages: 6");
        System.out.println("Unique sensor readings: 2");
        System.out.println("Voluntary checkpoints: 4");

        System.out.println(
            "Deterministic in-memory dependency model.");

        System.out.println(
            "\n========== UNCOORDINATED ==========");

        Run uncoordinated = new Run("UNCOORDINATED");

        uncoordinated.scenario();

        Result a = uncoordinated.evaluate();

        System.out.println(
            "\n========== COMMUNICATION-INDUCED ==========");

        Run induced = new Run("INDUCED");

        induced.scenario();

        Result b = induced.evaluate();

        compare(a, b);

        System.out.println(
            "\nSTAGE 11 COMPLETE: BOTH RECOVERY LINES CONSISTENT");

        System.out.println(
            "Rollback metrics exclude the initial unavailable checkpoint.");

        System.out.println(
            "Trace events represent SEND and RECEIVE operations.");

        System.out.println(
            "Epoch metadata assumes a 4-byte integer per message.");

        System.out.println(
            "Metadata overhead is modeled, not measured TCP traffic.");

        System.out.println(
            "Forced checkpoints may share the same event position.");

        System.out.println(
            "No actual JVM crash, disk writes or network recovery measured.");

        System.out.println(
            "Epoch forcing alone does not guarantee domino-effect freedom.");

        System.out.println(
            "This educational prototype does not implement HMNR.");
    }
}