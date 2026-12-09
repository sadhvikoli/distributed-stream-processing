package edu.project.stream;

import java.util.*;

/**
 * Stage 10: Sensor message dependencies and
 * cascading rollback under uncoordinated checkpointing.
 *
 * Deterministic in-memory event-trace model.
 */
public final class UncoordinatedDominoExperiment {

    private static final int PROCESSES = 3;

    private static final String[] ROLES = {
            "Sensor ingestion",
            "Temperature aggregation",
            "Alert analysis"
    };

    private static final SensorReading READING = SensorDataGenerator.generate(6);

    // ==========================================
    // TRACE EVENT
    // ==========================================

    private record Event(
            int process,
            String description) {
    }

    // ==========================================
    // MESSAGE DEPENDENCY
    // ==========================================

    private record Message(
            String id,
            int sender,
            int sendPosition,
            int receiver,
            int receivePosition,
            SensorReading reading,
            String purpose) {
    }

    // ==========================================
    // LOCAL CHECKPOINT
    // ==========================================

    private record Checkpoint(
            String name,
            int position) {
    }

    // ==========================================
    // DISTRIBUTED EVENT TRACE
    // ==========================================

    private static final class Trace {

        final List<Event>[] events;
        final List<Checkpoint>[] checkpoints;

        final List<Message> messages = new ArrayList<>();

        @SuppressWarnings("unchecked")
        Trace() {

            events = new List[PROCESSES];

            checkpoints = new List[PROCESSES];

            for (int p = 0; p < PROCESSES; p++) {

                events[p] = new ArrayList<>();

                checkpoints[p] = new ArrayList<>();

                checkpoints[p].add(
                        new Checkpoint("C0", 0));
            }
        }

        int event(
                int process,
                String description) {

            events[process].add(
                    new Event(process, description));

            return events[process].size();
        }

        void send(
                String id,
                int sender,
                int receiver,
                SensorReading reading,
                String purpose) {

            int sendPosition = event(
                    sender,
                    "SEND " + id
                            + " -> P" + (receiver + 1));

            int receivePosition = event(
                    receiver,
                    "RECEIVE " + id
                            + " <- P" + (sender + 1));

            messages.add(
                    new Message(
                            id,
                            sender,
                            sendPosition,
                            receiver,
                            receivePosition,
                            reading,
                            purpose));
        }

        void checkpoint(
                int process,
                String name) {

            checkpoints[process].add(
                    new Checkpoint(
                            name,
                            events[process].size()));
        }

        int totalEvents() {

            int total = 0;

            for (int p = 0; p < PROCESSES; p++) {

                total += events[p].size();
            }

            return total;
        }
    }

    // ==========================================
    // EXPERIMENT RESULT
    // ==========================================

    private static final class Result {

        int rollbackRounds;
        int rolledBackProcesses;
        int orphanReceives;
        int checkpointRollbackSteps;
        int replayedTraceEvents;
        int retainedTraceEvents;
        int retainedMessages;
        int replayedMessages;

        boolean consistent;
        boolean pass;
    }

    // ==========================================
    // CONSISTENCY VERIFICATION
    // ==========================================

    private static boolean consistent(
            Trace trace,
            int[] selected) {

        for (Message message : trace.messages) {

            int receiveCut = trace.checkpoints[message.receiver()]
                    .get(selected[message.receiver()])
                    .position();

            int sendCut = trace.checkpoints[message.sender()]
                    .get(selected[message.sender()])
                    .position();

            // A receive cannot be retained if its
            // corresponding send has been rolled back.

            if (receiveCut >= message.receivePosition()
                    && sendCut < message.sendPosition()) {

                return false;
            }
        }

        return true;
    }

    private static String line(
            Trace trace,
            int[] selected) {

        StringBuilder out = new StringBuilder();

        for (int p = 0; p < PROCESSES; p++) {

            if (p > 0) {

                out.append(" | ");
            }

            Checkpoint cp = trace.checkpoints[p]
                    .get(selected[p]);

            out.append("P")
                    .append(p + 1)
                    .append(":")
                    .append(cp.name())
                    .append("(events=")
                    .append(cp.position())
                    .append(")");
        }

        return out.toString();
    }

    // ==========================================
    // RECOVERY LINE SELECTION
    // ==========================================

    private static int[] recover(
            Trace trace,
            int[] latest,
            Result result) {

        int[] selected = latest.clone();

        Set<Integer> affectedProcesses = new HashSet<>();

        Set<String> orphanMessages = new HashSet<>();

        System.out.println(
                "Initial recovery candidates: "
                        + line(trace, selected));

        while (true) {

            boolean[] mustRollback = new boolean[PROCESSES];

            for (Message message : trace.messages) {

                Checkpoint receive = trace.checkpoints[message.receiver()]
                        .get(selected[message.receiver()]);

                Checkpoint send = trace.checkpoints[message.sender()]
                        .get(selected[message.sender()]);

                if (receive.position() >= message.receivePosition()
                        && send.position() < message.sendPosition()) {

                    orphanMessages.add(message.id());

                    System.out.printf(
                            "ORPHAN RECEIVE: %s%n",
                            message.id());

                    System.out.printf(
                            Locale.US,
                            "  Sensor: %s | Temperature: %.2f C%n",
                            message.reading().sensorId(),
                            message.reading().temperature());

                    System.out.printf(
                            "  RECEIVE retained in P%d:%s%n",
                            message.receiver() + 1,
                            receive.name());

                    System.out.printf(
                            "  SEND absent from P%d:%s%n",
                            message.sender() + 1,
                            send.name());

                    mustRollback[message.receiver()] = true;
                }
            }

            boolean changed = false;

            for (int p = 0; p < PROCESSES; p++) {

                if (!mustRollback[p]) {

                    continue;
                }

                if (selected[p] == 0) {

                    throw new IllegalStateException(
                            "Initial checkpoint inconsistent");
                }

                String before = trace.checkpoints[p]
                        .get(selected[p])
                        .name();

                selected[p]--;

                affectedProcesses.add(p);

                result.checkpointRollbackSteps++;

                System.out.printf(
                        "  Round %d: P%d rolls back %s -> %s%n",
                        result.rollbackRounds + 1,
                        p + 1,
                        before,
                        trace.checkpoints[p]
                                .get(selected[p])
                                .name());

                changed = true;
            }

            if (!changed) {

                break;
            }

            result.rollbackRounds++;
        }

        result.rolledBackProcesses = affectedProcesses.size();

        result.orphanReceives = orphanMessages.size();

        result.consistent = consistent(trace, selected);

        if (!result.consistent) {

            throw new AssertionError(
                    "Recovery line inconsistent");
        }

        System.out.println(
                "Consistent recovery line: "
                        + line(trace, selected));

        return selected;
    }

    // ==========================================
    // SENSOR MESSAGE TRACE
    // ==========================================

    private static Trace buildDominoTrace() {

        Trace trace = new Trace();

        // P1 checkpoints before forwarding the reading.

        trace.checkpoint(0, "C1");

        trace.send(
                "m1",
                0,
                1,
                READING,
                "Forward temperature reading");

        // P2 checkpoints after receiving m1.

        trace.checkpoint(1, "C1");

        trace.send(
                "m2",
                1,
                2,
                READING,
                "Forward reading for alert analysis");

        // P3 checkpoints after receiving m2.

        trace.checkpoint(2, "C1");

        trace.send(
                "m3",
                2,
                0,
                READING,
                "Return high-temperature alert feedback");

        // P1's newest checkpoint becomes unavailable
        // in the uncoordinated recovery experiment.

        trace.checkpoint(0, "C2");

        return trace;
    }

    // ==========================================
    // PRINT MESSAGE DEPENDENCIES
    // ==========================================

    private static void printTrace(Trace trace) {

        System.out.println("\nMessage dependencies:");

        for (Message message : trace.messages) {

            System.out.printf(
                    Locale.US,
                    "%s: P%d -> P%d | %s | %.2f C%n",
                    message.id(),
                    message.sender() + 1,
                    message.receiver() + 1,
                    message.purpose(),
                    message.reading().temperature());
        }
    }

    // ==========================================
    // CALCULATE RECOVERY OVERHEAD
    // ==========================================

    private static void calculateMetrics(
            Trace trace,
            int[] selected,
            Result result) {

        System.out.println(
                "\nPer-process rollback overhead:");

        for (int p = 0; p < PROCESSES; p++) {

            int finalPosition = trace.events[p].size();

            int recoveredPosition = trace.checkpoints[p]
                    .get(selected[p])
                    .position();

            int lost = finalPosition - recoveredPosition;

            result.replayedTraceEvents += lost;

            result.retainedTraceEvents += recoveredPosition;

            System.out.printf(
                    "P%d (%s): final=%d retained=%d replay=%d%n",
                    p + 1,
                    ROLES[p],
                    finalPosition,
                    recoveredPosition,
                    lost);
        }

        for (Message message : trace.messages) {

            int sendCut = trace.checkpoints[message.sender()]
                    .get(selected[message.sender()])
                    .position();

            int receiveCut = trace.checkpoints[message.receiver()]
                    .get(selected[message.receiver()])
                    .position();

            boolean sendRetained = sendCut >= message.sendPosition();

            boolean receiveRetained = receiveCut >= message.receivePosition();

            if (sendRetained && receiveRetained) {

                result.retainedMessages++;

            } else {

                result.replayedMessages++;
            }
        }

        if (result.retainedTraceEvents
                + result.replayedTraceEvents != trace.totalEvents()) {

            throw new AssertionError(
                    "Trace accounting mismatch");
        }
    }

    // ==========================================
    // EXPERIMENT A: UNCOORDINATED
    // ==========================================

    private static Result domino() {

        System.out.println(
                "\n========== UNCOORDINATED CHECKPOINTING ==========");

        Trace trace = buildDominoTrace();

        Result result = new Result();

        printTrace(trace);

        // P1 cannot use C2.
        // P2 and P3 retain their latest C1 initially.

        int[] latest = { 1, 1, 1 };

        System.out.println(
                "\nInjected fault: P1 checkpoint C2 unavailable");

        System.out.println(
                "P1 must initially restore C1.");

        int[] recovered = recover(trace, latest, result);

        int[] expected = { 1, 0, 0 };

        if (!Arrays.equals(recovered, expected)) {

            throw new AssertionError(
                    "Unexpected recovery line");
        }

        calculateMetrics(
                trace,
                recovered,
                result);

        if (result.rollbackRounds != 1
                || result.rolledBackProcesses != 2
                || result.orphanReceives != 2
                || result.replayedTraceEvents != 6) {

            throw new AssertionError(
                    "Unexpected domino-effect metrics");
        }

        result.pass = true;

        System.out.println(
                "\nDOMINO EFFECT: PASS");

        return result;
    }

    // ==========================================
    // EXPERIMENT B: COORDINATED
    // ==========================================

    private static Result coordinated() {

        System.out.println(
                "\n========== COORDINATED CHECKPOINTING ==========");

        Trace trace = buildDominoTrace();

        Result result = new Result();

        printTrace(trace);

        // Create a consistent global checkpoint
        // after all three messages are delivered.

        for (int p = 0; p < PROCESSES; p++) {

            trace.checkpoint(p, "GLOBAL");
        }

        int[] global = {
                trace.checkpoints[0].size() - 1,
                trace.checkpoints[1].size() - 1,
                trace.checkpoints[2].size() - 1
        };

        if (!consistent(trace, global)) {

            throw new AssertionError(
                    "Global checkpoint inconsistent");
        }

        System.out.println(
                "\nCommitted global checkpoint: "
                        + line(trace, global));

        int[] recovered = recover(trace, global, result);

        if (!Arrays.equals(recovered, global)) {

            throw new AssertionError(
                    "Unexpected coordinated rollback");
        }

        calculateMetrics(
                trace,
                recovered,
                result);

        if (result.rollbackRounds != 0
                || result.replayedTraceEvents != 0) {

            throw new AssertionError(
                    "Unexpected recovery overhead");
        }

        result.pass = true;

        System.out.println(
                "\nCOORDINATED RECOVERY: PASS");

        return result;
    }

    // ==========================================
    // COMPARISON
    // ==========================================

    private static void printMetric(
            String label,
            int a,
            int b) {

        System.out.printf(
                "%-37s %15d %15d%n",
                label,
                a,
                b);
    }

    private static void compare(
            Result a,
            Result b) {

        System.out.println(
                "\n================ RECOVERY COMPARISON ================");

        System.out.printf(
                "%-37s %15s %15s%n",
                "Metric",
                "UNCOORDINATED",
                "COORDINATED");

        printMetric(
                "Cascading rollback rounds",
                a.rollbackRounds,
                b.rollbackRounds);

        printMetric(
                "Additional processes rolled back",
                a.rolledBackProcesses,
                b.rolledBackProcesses);

        printMetric(
                "Orphan receives detected",
                a.orphanReceives,
                b.orphanReceives);

        printMetric(
                "Additional checkpoint rollback steps",
                a.checkpointRollbackSteps,
                b.checkpointRollbackSteps);

        printMetric(
                "Retained trace events",
                a.retainedTraceEvents,
                b.retainedTraceEvents);

        printMetric(
                "Trace events requiring replay",
                a.replayedTraceEvents,
                b.replayedTraceEvents);

        printMetric(
                "Retained complete messages",
                a.retainedMessages,
                b.retainedMessages);

        printMetric(
                "Messages requiring reconstruction",
                a.replayedMessages,
                b.replayedMessages);

        System.out.printf(
                "%-37s %15s %15s%n",
                "Consistent recovery line",
                a.consistent ? "YES" : "NO",
                b.consistent ? "YES" : "NO");

        System.out.printf(
                "%-37s %15s %15s%n",
                "Correctness",
                a.pass ? "PASS" : "FAIL",
                b.pass ? "PASS" : "FAIL");
    }

    // ==========================================
    // MAIN
    // ==========================================

    public static void main(String[] args) {

        System.out.println(
                "STAGE 10: SENSOR CHECKPOINTS"
                        + " AND THE DOMINO EFFECT");

        System.out.println("Processes: 3");

        System.out.println("Messages: 3");

        System.out.println(
                "Sensor reading: " + READING.serialize());

        System.out.println(
                "High-temperature reading: "
                        + READING.isHighTemperature());

        System.out.println(
                "Deterministic in-memory dependency trace.");

        Result uncoordinated = domino();

        Result coordinated = coordinated();

        compare(uncoordinated, coordinated);

        System.out.println(
                "\nSTAGE 10 COMPLETE:"
                        + " DOMINO PASS | COORDINATED PASS");

        System.out.println(
                "Rollback metrics exclude P1's initial"
                        + " forced checkpoint selection.");

        System.out.println(
                "Trace events represent SEND and RECEIVE"
                        + " operations, not unique sensor readings.");

        System.out.println(
                "Replay requirements are calculated,"
                        + " not executed over TCP.");

        System.out.println(
                "The coordinated scenario assumes its"
                        + " global checkpoint remains available.");

        System.out.println(
                "No actual JVM crash, disk durability"
                        + " or recovery timing is measured.");
    }
}