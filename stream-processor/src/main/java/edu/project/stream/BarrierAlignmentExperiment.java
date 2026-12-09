package edu.project.stream;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

/**
 * Stage 8: Temperature sensor processing using
 * aligned and unaligned checkpoint barriers.
 */
public class BarrierAlignmentExperiment {

    static final int BEFORE = 10;
    static final int AFTER = 10;
    static final int SLOW_BARRIER_MS = 300;

    static final String[] CHANNELS = {"A", "B"};

    enum Mode {
        ALIGNED, UNALIGNED
    }

    // ==========================================
    // SENSOR DATA GENERATION
    // ==========================================

    static SensorReading generateReading(
            String channel, int id) {

        int globalId = channel.equals("A")
                ? id
                : BEFORE + AFTER + id;

        SensorReading original =
                SensorDataGenerator.generate(globalId);

        return new SensorReading(
                globalId,
                "SENSOR-" + channel,
                original.temperature(),
                original.timestamp());
    }

    // ==========================================
    // MESSAGE
    // ==========================================

    static class Message {

        final String channel;
        final String type;
        final int id;
        final SensorReading reading;

        Message(String channel, String type,
                int id, SensorReading reading) {

            this.channel = channel;
            this.type = type;
            this.id = id;
            this.reading = reading;
        }
    }

    // ==========================================
    // OPERATOR STATE
    // ==========================================

    static class OperatorState {

        final Map<String, TemperatureState> aggregates =
                new LinkedHashMap<>();

        final Map<String, Integer> lastEvent =
                new LinkedHashMap<>();

        OperatorState() {

            for (String channel : CHANNELS) {

                aggregates.put(
                        channel,
                        new TemperatureState());

                lastEvent.put(channel, 0);
            }
        }

        void process(Message message) {

            String channel = message.channel;

            int expectedId =
                    lastEvent.get(channel) + 1;

            check(
                    message.id == expectedId,
                    "Unexpected event on "
                            + channel
                            + ": "
                            + message.id);

            aggregates.get(channel)
                    .process(message.reading);

            lastEvent.put(channel, message.id);
        }

        OperatorState copy() {

            OperatorState result =
                    new OperatorState();

            for (String channel : CHANNELS) {

                result.aggregates.put(
                        channel,
                        TemperatureState.deserialize(
                                aggregates.get(channel)
                                        .serialize()));

                result.lastEvent.put(
                        channel,
                        lastEvent.get(channel));
            }

            return result;
        }

        int count() {

            return lastEvent.values()
                    .stream()
                    .mapToInt(Integer::intValue)
                    .sum();
        }

        String serialize() {

            StringBuilder result =
                    new StringBuilder();

            for (String channel : CHANNELS) {

                result.append(channel)
                        .append("|")
                        .append(lastEvent.get(channel))
                        .append("|")
                        .append(
                                aggregates.get(channel)
                                        .serialize())
                        .append("\n");
            }

            return result.toString();
        }

        void print(String label) {

            System.out.println(label);

            for (String channel : CHANNELS) {

                System.out.println(
                        "Sensor " + channel
                                + " | "
                                + aggregates.get(channel));
            }
        }
    }

    // ==========================================
    // EXPECTED STATE
    // ==========================================

    static OperatorState expectedState(int records) {

        OperatorState expected =
                new OperatorState();

        for (String channel : CHANNELS) {

            for (int id = 1; id <= records; id++) {

                expected.process(
                        new Message(
                                channel,
                                "EVENT",
                                id,
                                generateReading(channel, id)));
            }
        }

        return expected;
    }

    // ==========================================
    // EXPERIMENT OUTCOME
    // ==========================================

    static class Outcome {

        Mode mode;

        double barrierSpanMs;
        double snapshotStartDelayMs;
        double snapshotCaptureMs;
        double elapsedMs;
        double throughput;

        int buffered;
        int operatorRecords;
        int channelRecords;
        int processed;

        int operatorBytes;
        int channelBytes;

        boolean pass;
    }

    // ==========================================
    // MERGE OPERATOR
    // ==========================================

    static class Merge {

        final Mode mode;

        final BlockingQueue<Message> incoming =
                new LinkedBlockingQueue<>();

        final Set<String> barriers =
                new HashSet<>();

        final Set<String> endedChannels =
                new HashSet<>();

        final OperatorState state =
                new OperatorState();

        final List<Message> channelState =
                new ArrayList<>();

        final List<Message> buffered =
                new ArrayList<>();

        OperatorState snapshot;

        long firstBarrierNs;
        long completedNs;

        long snapshotStartedNs;
        long snapshotFinishedNs;

        int maxBuffered;

        boolean checkpointCompleted;

        Merge(Mode mode) {

            this.mode = mode;
        }

        void process(Message message) {

            state.process(message);
        }

        // Capture a separate operator-state snapshot.

        void captureSnapshot() {

            snapshotStartedNs =
                    System.nanoTime();

            snapshot = state.copy();

            snapshotFinishedNs =
                    System.nanoTime();

            System.out.println(
                    "Operator snapshot captured"
                            + " | Readings: "
                            + snapshot.count());
        }

        // ======================================
        // HANDLE INCOMING MESSAGES
        // ======================================

        void handle(Message message) {

            check(
                    !endedChannels.contains(message.channel),
                    "Message after END");

            if (message.type.equals("END")) {

                check(
                        endedChannels.add(message.channel),
                        "Duplicate END");

                return;
            }

            // ----------------------------------
            // CHECKPOINT BARRIER
            // ----------------------------------

            if (message.type.equals("BARRIER")) {

                check(
                        message.id == 1,
                        "Unexpected checkpoint ID");

                check(
                        barriers.add(message.channel),
                        "Duplicate barrier");

                System.out.println(
                        "Barrier received from Source "
                                + message.channel);

                // First barrier.

                if (barriers.size() == 1) {

                    firstBarrierNs =
                            System.nanoTime();

                    if (mode == Mode.UNALIGNED) {

                        captureSnapshot();
                    }
                }

                // Both barriers have arrived.

                if (barriers.size() == 2) {

                    completedNs =
                            System.nanoTime();

                    if (mode == Mode.ALIGNED) {

                        captureSnapshot();
                    }

                    checkpointCompleted = true;

                    System.out.println(
                            "Checkpoint completed"
                                    + " | Operator records: "
                                    + snapshot.count()
                                    + " | Channel records: "
                                    + channelState.size());

                    // Release buffered post-barrier events.

                    if (mode == Mode.ALIGNED) {

                        for (Message pending : buffered) {

                            process(pending);
                        }

                        buffered.clear();
                    }
                }

                return;
            }

            check(
                    message.type.equals("EVENT"),
                    "Unexpected message type");

            // ----------------------------------
            // ALIGNED CHECKPOINTING
            // ----------------------------------

            if (mode == Mode.ALIGNED
                    && !checkpointCompleted
                    && barriers.contains(message.channel)) {

                buffered.add(message);

                maxBuffered = Math.max(
                        maxBuffered,
                        buffered.size());

                return;
            }

            // ----------------------------------
            // UNALIGNED CHECKPOINTING
            // ----------------------------------

            if (mode == Mode.UNALIGNED
                    && !checkpointCompleted
                    && barriers.size() == 1
                    && !barriers.contains(message.channel)) {

                // Preserve complete reading payload,
                // not just the event ID.

                channelState.add(message);
            }

            process(message);
        }
    }

    // ==========================================
    // SOURCE PROCESSING THREAD
    // ==========================================

    static void sender(
            int port,
            String channel,
            CountDownLatch start,
            BlockingQueue<Throwable> errors) {

        try (
                Socket socket =
                        new Socket("127.0.0.1", port);

                PrintWriter out =
                        new PrintWriter(
                                socket.getOutputStream(),
                                true)) {

            socket.setTcpNoDelay(true);

            out.println("HELLO " + channel);

            start.await();

            // Send pre-checkpoint readings.

            for (int id = 1; id <= BEFORE; id++) {

                SensorReading reading =
                        generateReading(channel, id);

                out.println(
                        "EVENT " + id + " "
                                + reading.serialize());

                Thread.sleep(3);

                if (channel.equals("B") && id == 5) {

                    System.out.println(
                            "Source B stalled for "
                                    + SLOW_BARRIER_MS
                                    + " ms");

                    Thread.sleep(SLOW_BARRIER_MS);
                }
            }

            out.println("BARRIER 1");

            // Send post-checkpoint readings.

            for (int id = BEFORE + 1;
                 id <= BEFORE + AFTER;
                 id++) {

                SensorReading reading =
                        generateReading(channel, id);

                out.println(
                        "EVENT " + id + " "
                                + reading.serialize());

                Thread.sleep(3);
            }

            out.println("END");

            if (out.checkError()) {

                throw new IOException(
                        "Sender disconnected: "
                                + channel);
            }

        } catch (Throwable e) {

            errors.add(e);
        }
    }

    // ==========================================
    // TCP CHANNEL READER
    // ==========================================

    static void readChannel(
            Socket socket,
            Merge merge,
            BlockingQueue<Throwable> errors) {

        try (
                socket;

                BufferedReader reader =
                        new BufferedReader(
                                new InputStreamReader(
                                        socket.getInputStream()))) {

            socket.setSoTimeout(10000);

            String hello =
                    reader.readLine();

            if (hello == null
                    || !hello.matches("HELLO [AB]")) {

                throw new IOException(
                        "Invalid handshake: " + hello);
            }

            String channel =
                    hello.substring(6);

            String line;

            boolean ended = false;

            while ((line = reader.readLine()) != null) {

                if (line.equals("END")) {

                    merge.incoming.put(
                            new Message(
                                    channel,
                                    "END",
                                    0,
                                    null));

                    ended = true;

                    break;
                }

                String[] parts =
                        line.split(" ", 3);

                if (parts[0].equals("EVENT")
                        && parts.length == 3) {

                    int id =
                            Integer.parseInt(parts[1]);

                    SensorReading reading =
                            SensorReading.deserialize(
                                    parts[2]);

                    SensorReading expected =
                            generateReading(channel, id);

                    check(
                            reading.equals(expected),
                            "Invalid sensor payload");

                    merge.incoming.put(
                            new Message(
                                    channel,
                                    "EVENT",
                                    id,
                                    reading));

                } else if (
                        parts[0].equals("BARRIER")
                                && parts.length == 2) {

                    merge.incoming.put(
                            new Message(
                                    channel,
                                    "BARRIER",
                                    Integer.parseInt(parts[1]),
                                    null));

                } else {

                    throw new IOException(
                            "Bad message: " + line);
                }
            }

            if (!ended) {

                throw new EOFException(
                        "Channel " + channel
                                + " ended early");
            }

        } catch (Throwable e) {

            errors.add(e);
        }
    }

    // ==========================================
    // VALIDATION
    // ==========================================

    static void check(
            boolean condition,
            String message) {

        if (!condition) {

            throw new IllegalStateException(message);
        }
    }

    static int payloadBytes(String value) {

        return value.getBytes(
                StandardCharsets.UTF_8).length;
    }

    static int channelStateBytes(
            List<Message> messages) {

        int bytes = 0;

        for (Message message : messages) {

            bytes += payloadBytes(
                    message.channel + "|"
                            + message.id + "|"
                            + message.reading.serialize()
                            + "\n");
        }

        return bytes;
    }

    // ==========================================
    // RUN EXPERIMENT
    // ==========================================

    static Outcome run(Mode mode) throws Exception {

        System.out.println(
                "\n========== " + mode + " ==========");

        Merge merge =
                new Merge(mode);

        BlockingQueue<Throwable> errors =
                new LinkedBlockingQueue<>();

        CountDownLatch start =
                new CountDownLatch(1);

        ExecutorService pool =
                Executors.newFixedThreadPool(4);

        try (
                ServerSocket server =
                        new ServerSocket(
                                0,
                                2,
                                InetAddress.getLoopbackAddress())) {

            int port =
                    server.getLocalPort();

            server.setSoTimeout(5000);

            pool.submit(
                    () -> sender(
                            port, "A", start, errors));

            pool.submit(
                    () -> sender(
                            port, "B", start, errors));

            try (
                    Socket one = server.accept();
                    Socket two = server.accept()) {

                pool.submit(
                        () -> readChannel(
                                one, merge, errors));

                pool.submit(
                        () -> readChannel(
                                two, merge, errors));

                long startNs =
                        System.nanoTime();

                start.countDown();

                long deadline =
                        System.nanoTime()
                                + TimeUnit.SECONDS.toNanos(12);

                while (merge.endedChannels.size() < 2
                        && System.nanoTime() < deadline) {

                    Throwable error =
                            errors.peek();

                    if (error != null) {

                        throw new IllegalStateException(
                                "TCP thread failed",
                                error);
                    }

                    Message message =
                            merge.incoming.poll(
                                    100,
                                    TimeUnit.MILLISECONDS);

                    if (message != null) {

                        merge.handle(message);
                    }
                }

                long finishNs =
                        System.nanoTime();

                check(
                        merge.endedChannels.size() == 2,
                        "Timed out waiting for inputs");

                check(
                        errors.isEmpty(),
                        "TCP thread error: "
                                + errors.peek());

                check(
                        merge.checkpointCompleted,
                        "Checkpoint did not complete");

                check(
                        merge.snapshot != null,
                        "Missing operator snapshot");

                // ==================================
                // VERIFY FINAL OPERATOR STATE
                // ==================================

                OperatorState expectedFinal =
                        expectedState(BEFORE + AFTER);

                check(
                        merge.state.serialize()
                                .equals(
                                        expectedFinal.serialize()),
                        "Incorrect final state");

                // ==================================
                // RECONSTRUCT CHECKPOINT STATE
                // ==================================

                OperatorState restored =
                        merge.snapshot.copy();

                for (Message reading : merge.channelState) {

                    restored.process(reading);
                }

                OperatorState expectedCheckpoint =
                        expectedState(BEFORE);

                check(
                        restored.serialize()
                                .equals(
                                        expectedCheckpoint.serialize()),
                        "Inconsistent checkpoint state");

                check(
                        merge.snapshot.count()
                                + merge.channelState.size()
                                == BEFORE * CHANNELS.length,
                        "Incorrect checkpoint record count");

                // ==================================
                // PRINT VERIFIED STATES
                // ==================================

                merge.snapshot.print(
                        "\nCaptured operator snapshot:");

                restored.print(
                        "\nReconstructed checkpoint state:");

                merge.state.print(
                        "\nFinal operator state:");

                // ==================================
                // PERFORMANCE METRICS
                // ==================================

                Outcome result =
                        new Outcome();

                result.mode = mode;

                result.barrierSpanMs =
                        (merge.completedNs
                                - merge.firstBarrierNs)
                                / 1_000_000.0;

                result.snapshotStartDelayMs =
                        (merge.snapshotStartedNs
                                - merge.firstBarrierNs)
                                / 1_000_000.0;

                result.snapshotCaptureMs =
                        (merge.snapshotFinishedNs
                                - merge.snapshotStartedNs)
                                / 1_000_000.0;

                result.elapsedMs =
                        (finishNs - startNs)
                                / 1_000_000.0;

                result.processed =
                        merge.state.count();

                result.throughput =
                        result.processed * 1000.0
                                / result.elapsedMs;

                result.buffered =
                        merge.maxBuffered;

                result.operatorRecords =
                        merge.snapshot.count();

                result.channelRecords =
                        merge.channelState.size();

                result.operatorBytes =
                        payloadBytes(
                                merge.snapshot.serialize());

                result.channelBytes =
                        channelStateBytes(
                                merge.channelState);

                result.pass = true;

                System.out.println(
                        "\nCorrectness: PASS");

                return result;
            }

        } finally {

            start.countDown();

            pool.shutdownNow();

            pool.awaitTermination(
                    3,
                    TimeUnit.SECONDS);
        }
    }

    // ==========================================
    // TABLE HELPERS
    // ==========================================

    static void printDouble(
            String metric,
            double aligned,
            double unaligned) {

        System.out.printf(
                Locale.US,
                "%-36s %12.3f %12.3f%n",
                metric,
                aligned,
                unaligned);
    }

    static void printInt(
            String metric,
            int aligned,
            int unaligned) {

        System.out.printf(
                "%-36s %12d %12d%n",
                metric,
                aligned,
                unaligned);
    }

    // ==========================================
    // MAIN
    // ==========================================

    public static void main(String[] args)
            throws Exception {

        System.out.println(
                "STAGE 8: SENSOR BARRIER ALIGNMENT");

        System.out.println(
                "Two TCP input channels");

        System.out.println(
                "20 readings per channel");

        System.out.println(
                "Checkpoint after 10 readings per channel");

        System.out.println(
                "Source B stalls after event 5 for "
                        + SLOW_BARRIER_MS + " ms");

        Outcome aligned =
                run(Mode.ALIGNED);

        Outcome unaligned =
                run(Mode.UNALIGNED);

        System.out.println();

        System.out.println(
                "================ CHECKPOINT COMPARISON ================");

        System.out.printf(
                "%-36s %12s %12s%n",
                "Metric",
                "ALIGNED",
                "UNALIGNED");

        printDouble(
                "Barrier span (ms)",
                aligned.barrierSpanMs,
                unaligned.barrierSpanMs);

        printDouble(
                "Snapshot start delay (ms)",
                aligned.snapshotStartDelayMs,
                unaligned.snapshotStartDelayMs);

        printDouble(
                "Snapshot capture time (ms)",
                aligned.snapshotCaptureMs,
                unaligned.snapshotCaptureMs);

        printDouble(
                "Execution time (ms)",
                aligned.elapsedMs,
                unaligned.elapsedMs);

        printDouble(
                "Throughput (events/sec)",
                aligned.throughput,
                unaligned.throughput);

        printInt(
                "Max buffered readings",
                aligned.buffered,
                unaligned.buffered);

        printInt(
                "Operator snapshot records",
                aligned.operatorRecords,
                unaligned.operatorRecords);

        printInt(
                "Channel-state records",
                aligned.channelRecords,
                unaligned.channelRecords);

        printInt(
                "Total checkpoint records",
                aligned.operatorRecords
                        + aligned.channelRecords,
                unaligned.operatorRecords
                        + unaligned.channelRecords);

        printInt(
                "Operator payload bytes",
                aligned.operatorBytes,
                unaligned.operatorBytes);

        printInt(
                "Channel-state payload bytes",
                aligned.channelBytes,
                unaligned.channelBytes);

        printInt(
                "Total checkpoint payload bytes",
                aligned.operatorBytes
                        + aligned.channelBytes,
                unaligned.operatorBytes
                        + unaligned.channelBytes);

        printInt(
                "Readings processed",
                aligned.processed,
                unaligned.processed);

        System.out.printf(
                "%-36s %12s %12s%n",
                "Correctness",
                aligned.pass ? "PASS" : "FAIL",
                unaligned.pass ? "PASS" : "FAIL");

        System.out.println();

        System.out.println(
                "Barrier span measures first to second"
                        + " barrier arrival at the operator.");

        System.out.println(
                "Snapshot start delay measures first"
                        + " barrier to snapshot initiation.");

        System.out.println(
                "Snapshot capture time measures"
                        + " in-memory operator-state copying.");

        System.out.println(
                "Payload sizes use UTF-8 serialized state,"
                        + " not JVM memory or disk usage.");

        System.out.println(
                "Checkpoint records represent readings"
                        + " summarized by operator state"
                        + " or preserved in channel state.");

        System.out.println(
                "Snapshots are in memory.");

        System.out.println(
                "Checkpoint reconstruction is verified,"
                        + " but no process crash is injected.");

        System.out.println(
                "All timings are actual elapsed measurements.");
    }
}