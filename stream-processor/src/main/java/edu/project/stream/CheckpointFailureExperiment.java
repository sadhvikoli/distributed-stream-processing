package edu.project.stream;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32;

/**
 * Stage 12: Atomic temperature sensor checkpointing
 * with actual JVM failure during checkpoint creation.
 */
public final class CheckpointFailureExperiment {

    private static final int TOTAL = 30;
    private static final int MAGIC = 0x43503133;
    private static final int PARTIAL_BYTES = 9;

    private static final String COMMITTED = "committed.chk";
    private static final String TEMP = "pending.chk.tmp";

    private static final Path ROOT =
            Path.of("sensor-stage12-checkpoints");

    // ==========================================
    // SENSOR STATE
    // ==========================================

    private record State(
            int lastId,
            String aggregate,
            long digest) {

        State next(SensorReading reading) {

            int id = reading.eventId();

            require(id == lastId + 1,
                    "Unexpected event " + id);

            require(reading.equals(
                    SensorDataGenerator.generate(id)),
                    "Incorrect sensor payload");

            TemperatureState temperature =
                    TemperatureState.deserialize(aggregate);

            temperature.process(reading);

            long nextDigest = digest;

            for (byte value : reading.serialize()
                    .getBytes(StandardCharsets.UTF_8)) {

                nextDigest = nextDigest * 31
                        + Byte.toUnsignedInt(value);
            }

            return new State(
                    id,
                    temperature.serialize(),
                    nextDigest);
        }

        TemperatureState temperature() {
            return TemperatureState.deserialize(aggregate);
        }
    }

    private static State initial() {

        return new State(
                0,
                new TemperatureState().serialize(),
                7L);
    }

    private static State expectedState(int count) {

        State state = initial();

        for (int id = 1; id <= count; id++) {

            state = state.next(
                    SensorDataGenerator.generate(id));
        }

        return state;
    }

    private static void require(
            boolean condition, String message) {

        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    private static double ms(long nanos) {
        return nanos / 1_000_000.0;
    }

    // ==========================================
    // CHECKPOINT ENCODING AND CRC32
    // ==========================================

    private static byte[] encode(State state)
            throws IOException {

        ByteArrayOutputStream buffer =
                new ByteArrayOutputStream();

        try (DataOutputStream out =
                     new DataOutputStream(buffer)) {

            out.writeInt(MAGIC);
            out.writeInt(state.lastId());
            out.writeUTF(state.aggregate());
            out.writeLong(state.digest());
            out.flush();
        }

        byte[] payload = buffer.toByteArray();

        CRC32 crc = new CRC32();
        crc.update(payload);

        return ByteBuffer
                .allocate(payload.length + Long.BYTES)
                .put(payload)
                .putLong(crc.getValue())
                .array();
    }

    private static State decode(byte[] bytes)
            throws IOException {

        if (bytes.length < 26) {

            throw new IOException(
                    "Incomplete checkpoint: "
                            + bytes.length + " bytes");
        }

        int payloadLength =
                bytes.length - Long.BYTES;

        CRC32 crc = new CRC32();

        crc.update(bytes, 0, payloadLength);

        long storedCrc = ByteBuffer.wrap(
                bytes,
                payloadLength,
                Long.BYTES).getLong();

        if (storedCrc != crc.getValue()) {

            throw new IOException(
                    "Checkpoint CRC32 mismatch");
        }

        try (DataInputStream in =
                     new DataInputStream(
                             new ByteArrayInputStream(
                                     bytes, 0, payloadLength))) {

            if (in.readInt() != MAGIC) {

                throw new IOException(
                        "Invalid checkpoint format");
            }

            State state = new State(
                    in.readInt(),
                    in.readUTF(),
                    in.readLong());

            if (in.read() != -1) {

                throw new IOException(
                        "Unexpected checkpoint bytes");
            }

            if (state.lastId() < 0
                    || state.lastId() > TOTAL
                    || state.temperature().getCount()
                    != state.lastId()) {

                throw new IOException(
                        "Checkpoint state mismatch");
            }

            return state;
        }
    }

    // ==========================================
    // RESTORE LAST COMMITTED CHECKPOINT
    // ==========================================

    private static State restore(Path dir)
            throws IOException {

        Path committed = dir.resolve(COMMITTED);

        // Temporary files are never used for recovery.

        return Files.exists(committed)
                ? decode(Files.readAllBytes(committed))
                : initial();
    }

    // ==========================================
    // ATOMIC CHECKPOINT CREATION
    // ==========================================

    private static void durableCheckpoint(
            Path dir,
            State state,
            boolean crash) throws IOException {

        byte[] bytes = encode(state);

        Path tmp = dir.resolve(TEMP);

        try (FileChannel channel = FileChannel.open(
                tmp,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE)) {

            if (crash) {

                ByteBuffer partial = ByteBuffer.wrap(
                        bytes, 0, PARTIAL_BYTES);

                while (partial.hasRemaining()) {
                    channel.write(partial);
                }

                channel.force(true);

                System.out.printf(
                        "PARTIAL_WRITE checkpoint=%d bytes=%d%n",
                        state.lastId(),
                        PARTIAL_BYTES);

                System.out.flush();

                // Abrupt JVM termination without cleanup.

                Runtime.getRuntime().halt(77);
            }

            ByteBuffer buffer = ByteBuffer.wrap(bytes);

            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }

            channel.force(true);
        }

        // Publish only a fully written checkpoint.

        Files.move(
                tmp,
                dir.resolve(COMMITTED),
                StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
    }

    // ==========================================
    // WORKER PROCESS
    // ==========================================

    private static void worker(Path dir)
            throws Exception {

        Files.createDirectories(dir);

        long restoreStarted = System.nanoTime();

        State state = restore(dir);

        double restoreMs =
                ms(System.nanoTime() - restoreStarted);

        System.out.printf(
                Locale.US,
                "READY restored=%d restore_ms=%.3f%n",
                state.lastId(),
                restoreMs);

        System.out.flush();

        BufferedReader in = new BufferedReader(
                new InputStreamReader(System.in));

        String line;

        while ((line = in.readLine()) != null) {

            String[] fields = line.split(" ", 3);

            switch (fields[0]) {

                case "EVENT" -> {

                    SensorReading reading =
                            SensorReading.deserialize(fields[1]);

                    state = state.next(reading);

                    System.out.println(
                            "ACK " + state.lastId());
                }

                case "CHECKPOINT" -> {

                    int expected =
                            Integer.parseInt(fields[1]);

                    require(expected == state.lastId(),
                            "Checkpoint boundary mismatch");

                    boolean crash =
                            fields.length > 2
                                    && fields[2].equals("CRASH");

                    long started = System.nanoTime();

                    durableCheckpoint(dir, state, crash);

                    double writeMs =
                            ms(System.nanoTime() - started);

                    System.out.printf(
                            Locale.US,
                            "COMMITTED %d bytes=%d write_ms=%.3f%n",
                            state.lastId(),
                            Files.size(dir.resolve(COMMITTED)),
                            writeMs);
                }

                case "STATE" -> {

                    System.out.printf(
                            "STATE %d %d %s%n",
                            state.lastId(),
                            state.digest(),
                            state.aggregate());
                }

                case "EXIT" -> {

                    System.out.println("BYE");
                    System.out.flush();
                    return;
                }

                default -> throw new IllegalArgumentException(line);
            }

            System.out.flush();
        }
    }

    // ==========================================
    // CHILD JVM MANAGEMENT
    // ==========================================

    private static final class Worker
            implements AutoCloseable {

        final Process process;
        final BufferedReader reader;
        final BufferedWriter writer;

        final double restartMs;
        final double restoreMs;
        final int restoredId;

        Worker(Path dir) throws Exception {

            long started = System.nanoTime();

            String java = Path.of(
                    System.getProperty("java.home"),
                    "bin", "java").toString();

            process = new ProcessBuilder(
                    java,
                    "-cp",
                    System.getProperty("java.class.path"),
                    CheckpointFailureExperiment.class.getName(),
                    "--worker",
                    dir.toString())
                    .redirectErrorStream(true)
                    .start();

            reader = new BufferedReader(
                    new InputStreamReader(
                            process.getInputStream()));

            writer = new BufferedWriter(
                    new OutputStreamWriter(
                            process.getOutputStream()));

            String ready = reader.readLine();

            if (ready == null
                    || !ready.startsWith("READY ")) {

                process.destroyForcibly();

                throw new IOException(
                        "Worker failed to start: " + ready);
            }

            restartMs = ms(System.nanoTime() - started);

            restoredId = (int) metric(ready, "restored");

            restoreMs = metric(ready, "restore_ms");

            System.out.println("  " + ready);
        }

        void send(String command) throws IOException {

            writer.write(command);
            writer.newLine();
            writer.flush();
        }

        String command(String command) throws Exception {

            send(command);

            String response = reader.readLine();

            if (response == null) {

                throw new IOException(
                        "Worker terminated after " + command);
            }

            return response;
        }

        void events(int first, int last)
                throws Exception {

            for (int id = first; id <= last; id++) {

                SensorReading reading =
                        SensorDataGenerator.generate(id);

                String ack = command(
                        "EVENT " + reading.serialize());

                require(
                        ack.equals("ACK " + id),
                        "Invalid acknowledgment: " + ack);
            }
        }

        String checkpoint(int id) throws Exception {

            String response = command(
                    "CHECKPOINT " + id + " NORMAL");

            require(
                    response.startsWith(
                            "COMMITTED " + id + " "),
                    "Checkpoint failed: " + response);

            System.out.println("  " + response);

            return response;
        }

        State state() throws Exception {

            String[] parts =
                    command("STATE").split(" ", 4);

            require(
                    parts.length == 4
                            && parts[0].equals("STATE"),
                    "Invalid state response");

            return new State(
                    Integer.parseInt(parts[1]),
                    parts[3],
                    Long.parseLong(parts[2]));
        }

        @Override
        public void close() {

            if (process.isAlive()) {

                try {
                    send("EXIT");
                } catch (IOException ignored) {
                }
            }

            try {

                if (!process.waitFor(
                        2, TimeUnit.SECONDS)) {

                    process.destroyForcibly();

                    process.waitFor(
                            2, TimeUnit.SECONDS);
                }

            } catch (InterruptedException e) {

                Thread.currentThread().interrupt();

                process.destroyForcibly();

            } finally {

                try {
                    reader.close();
                } catch (IOException ignored) {
                }

                try {
                    writer.close();
                } catch (IOException ignored) {
                }
            }
        }
    }

    // ==========================================
    // EXPERIMENT METRICS
    // ==========================================

    private static final class Result {

        State finalState;

        int completedCheckpoints;
        int failedCheckpoints;
        int crashes;
        int replayed;
        int newReadings;
        int restoredId;

        long checkpointBytes;
        long partialBytes;

        double totalCheckpointMs;
        double restoreMs;
        double restartMs;
        double replayMs;
        double recoveryMs;
        double elapsedMs;

        boolean pass;

        void recordCheckpoint(String response) {

            completedCheckpoints++;

            checkpointBytes =
                    (long) metric(response, "bytes");

            totalCheckpointMs +=
                    metric(response, "write_ms");
        }

        double averageCheckpointMs() {

            return completedCheckpoints == 0
                    ? 0
                    : totalCheckpointMs
                    / completedCheckpoints;
        }

        double throughput() {

            return TOTAL / (elapsedMs / 1000.0);
        }
    }

    private static double metric(
            String line, String name) {

        for (String token : line.split(" ")) {

            if (token.startsWith(name + "=")) {

                return Double.parseDouble(
                        token.substring(name.length() + 1));
            }
        }

        throw new IllegalArgumentException(
                "Missing metric " + name);
    }

    private static void reset(Path dir)
            throws IOException {

        Files.createDirectories(dir);

        // Remove only files belonging to this experiment.

        Files.deleteIfExists(dir.resolve(COMMITTED));
        Files.deleteIfExists(dir.resolve(TEMP));
    }

    // ==========================================
    // BASELINE: NO FAILURE
    // ==========================================

    private static Result baseline(Path dir)
            throws Exception {

        System.out.println(
                "\n========== BASELINE ==========");

        reset(dir);

        Result result = new Result();

        long started = System.nanoTime();

        try (Worker worker = new Worker(dir)) {

            require(worker.restoredId == 0,
                    "Baseline must start empty");

            for (int checkpoint : new int[]{10, 20, 30}) {

                worker.events(
                        checkpoint - 9,
                        checkpoint);

                result.recordCheckpoint(
                        worker.checkpoint(checkpoint));
            }

            result.finalState = worker.state();

            require(
                    result.finalState.equals(restore(dir)),
                    "Baseline committed state mismatch");

            require(
                    result.finalState.equals(
                            expectedState(TOTAL)),
                    "Incorrect baseline sensor state");
        }

        result.elapsedMs =
                ms(System.nanoTime() - started);

        result.pass = true;

        System.out.println(
                "Final baseline sensor state:");

        System.out.println(
                result.finalState.temperature());

        System.out.println("BASELINE: PASS");

        return result;
    }

    // ==========================================
    // FAILURE DURING CHECKPOINT 20
    // ==========================================

    private static Result crashDuringCheckpoint(
            Path dir,
            State expected) throws Exception {

        System.out.println(
                "\n========== MID-WRITE JVM CRASH ==========");

        reset(dir);

        Result result = new Result();

        byte[] committedBefore;

        long recoveryStarted;

        long started = System.nanoTime();

        try (Worker worker = new Worker(dir)) {

            worker.events(1, 10);

            result.recordCheckpoint(
                    worker.checkpoint(10));

            committedBefore =
                    Files.readAllBytes(
                            dir.resolve(COMMITTED));

            worker.events(11, 20);

            System.out.println(
                    "Live state before failed checkpoint:");

            System.out.println(
                    worker.state().temperature());

            System.out.println(
                    "Injecting failure during checkpoint 20");

            recoveryStarted = System.nanoTime();

            worker.send("CHECKPOINT 20 CRASH");

            String partial = worker.reader.readLine();

            require(
                    partial != null
                            && partial.startsWith("PARTIAL_WRITE"),
                    "Failure injection did not occur");

            System.out.println("  " + partial);

            require(
                    worker.process.waitFor(
                            5, TimeUnit.SECONDS)
                            && worker.process.exitValue() == 77,
                    "Unexpected worker termination");

            result.crashes++;
            result.failedCheckpoints++;

            System.out.println(
                    "WORKER JVM EXITED code=77");
        }

        // ======================================
        // VERIFY CHECKPOINT INTEGRITY
        // ======================================

        byte[] committedAfter =
                Files.readAllBytes(
                        dir.resolve(COMMITTED));

        require(
                Arrays.equals(
                        committedBefore,
                        committedAfter),
                "Committed checkpoint was overwritten");

        require(
                Files.exists(dir.resolve(TEMP)),
                "Missing partial checkpoint");

        result.partialBytes =
                Files.size(dir.resolve(TEMP));

        require(
                result.partialBytes == PARTIAL_BYTES,
                "Incorrect partial checkpoint length");

        require(
                restore(dir).equals(expectedState(10)),
                "Last committed checkpoint is invalid");

        System.out.println(
                "COMMITTED_CHECKPOINT_INTACT event=10");

        System.out.println(
                "Partial checkpoint bytes: "
                        + result.partialBytes);

        // Explicitly verify that the partial checkpoint
        // cannot be decoded as a valid checkpoint.

        boolean rejected = false;

        try {

            decode(Files.readAllBytes(dir.resolve(TEMP)));

        } catch (IOException e) {

            rejected = true;

            System.out.println(
                    "PARTIAL_CHECKPOINT_REJECTED: "
                            + e.getMessage());
        }

        require(rejected,
                "Incomplete checkpoint was accepted");

        // Verify that CRC32 detects a corrupted full file.

        byte[] corrupted = committedBefore.clone();

        corrupted[8] ^= 1;

        boolean corruptionRejected = false;

        try {

            decode(corrupted);

        } catch (IOException e) {

            corruptionRejected = true;

            System.out.println(
                    "CORRUPTED_CHECKPOINT_REJECTED: "
                            + e.getMessage());
        }

        require(corruptionRejected,
                "CRC32 failed to detect corruption");

        // ======================================
        // RESTART AND RECOVER
        // ======================================

        try (Worker restarted = new Worker(dir)) {

            result.restartMs = restarted.restartMs;
            result.restoreMs = restarted.restoreMs;
            result.restoredId = restarted.restoredId;

            State restored = restarted.state();

            require(
                    restored.equals(expectedState(10)),
                    "Incorrect restored sensor state");

            System.out.println(
                    "Restored sensor state:");

            System.out.println(restored.temperature());

            // Events 11-20 were processed before failure.
            // Events 21-30 are new readings.

            long replayStarted = System.nanoTime();

            restarted.events(11, 20);

            result.replayMs =
                    ms(System.nanoTime() - replayStarted);

            result.replayed = 10;

            // Recovery to the pre-crash processing boundary.

            require(
                    restarted.state().equals(
                            expectedState(20)),
                    "Replay produced incorrect state");

            result.recoveryMs =
                    ms(System.nanoTime() - recoveryStarted);

            System.out.println(
                    "RECOVERY COMPLETE at event 20");

            restarted.events(21, TOTAL);

            result.newReadings = 10;

            result.recordCheckpoint(
                    restarted.checkpoint(TOTAL));

            result.finalState = restarted.state();

            require(
                    result.finalState.equals(expected),
                    "Recovered state differs from baseline");

            require(
                    result.finalState.equals(restore(dir)),
                    "Final committed state mismatch");
        }

        require(
                !Files.exists(dir.resolve(TEMP)),
                "Temporary file remains after commit");

        result.elapsedMs =
                ms(System.nanoTime() - started);

        result.pass = true;

        System.out.println(
                "Final recovered sensor state:");

        System.out.println(
                result.finalState.temperature());

        System.out.println("CRASH RECOVERY: PASS");

        return result;
    }

    // ==========================================
    // RESULTS
    // ==========================================

    private static void printInt(
            String label, long a, long b) {

        System.out.printf(
                "%-40s %14d %14d%n",
                label, a, b);
    }

    private static void printDouble(
            String label, double a, double b) {

        System.out.printf(
                Locale.US,
                "%-40s %14.3f %14.3f%n",
                label, a, b);
    }

    private static void compare(Result a, Result b) {

        System.out.println(
                "\n================ CHECKPOINT FAILURE COMPARISON ================");

        System.out.printf(
                "%-40s %14s %14s%n",
                "Metric", "BASELINE", "CRASH+RECOVERY");

        printInt(
                "Final readings",
                a.finalState.lastId(),
                b.finalState.lastId());

        printInt(
                "Completed checkpoints",
                a.completedCheckpoints,
                b.completedCheckpoints);

        printInt(
                "Failed checkpoints",
                a.failedCheckpoints,
                b.failedCheckpoints);

        printInt(
                "Worker crashes",
                a.crashes,
                b.crashes);

        printInt(
                "Final checkpoint file bytes",
                a.checkpointBytes,
                b.checkpointBytes);

        printInt(
                "Partial checkpoint bytes",
                a.partialBytes,
                b.partialBytes);

        printInt(
                "Restored checkpoint event",
                a.restoredId,
                b.restoredId);

        printInt(
                "Previously processed readings replayed",
                a.replayed,
                b.replayed);

        printInt(
                "New readings after recovery",
                a.newReadings,
                b.newReadings);

        printDouble(
                "Average successful checkpoint (ms)",
                a.averageCheckpointMs(),
                b.averageCheckpointMs());

        printDouble(
                "Total successful checkpoint time (ms)",
                a.totalCheckpointMs,
                b.totalCheckpointMs);

        printDouble(
                "Total elapsed time (ms)",
                a.elapsedMs,
                b.elapsedMs);

        printDouble(
                "Effective throughput (events/sec)",
                a.throughput(),
                b.throughput());

        System.out.printf(
                "%-40s %14s %14s%n",
                "Final digest",
                "MATCH",
                a.finalState.digest() == b.finalState.digest()
                        ? "MATCH" : "MISMATCH");

        System.out.printf(
                "%-40s %14s %14s%n",
                "Correctness",
                a.pass ? "PASS" : "FAIL",
                b.pass ? "PASS" : "FAIL");

        System.out.println(
                "\n========== RECOVERY TIMING BREAKDOWN ==========");

        System.out.printf(
                Locale.US,
                "State restoration: %.3f ms%n",
                b.restoreMs);

        System.out.printf(
                Locale.US,
                "Restart to READY: %.3f ms%n",
                b.restartMs);

        System.out.printf(
                Locale.US,
                "Replay duration: %.3f ms%n",
                b.replayMs);

        System.out.printf(
                Locale.US,
                "Total recovery duration: %.3f ms%n",
                b.recoveryMs);
    }

    // ==========================================
    // MAIN
    // ==========================================

    public static void main(String[] args)
            throws Exception {

        if (args.length == 2
                && args[0].equals("--worker")) {

            worker(Path.of(args[1]));

            return;
        }

        System.out.println(
                "STAGE 12: ATOMIC SENSOR CHECKPOINT"
                        + " AND MID-WRITE JVM CRASH");

        System.out.println("Total readings: 30");
        System.out.println("Sensors: 3");
        System.out.println("Checkpoint interval: 10");
        System.out.println("Failure during checkpoint 20");
        System.out.println("Integrity verification: CRC32");

        Result baseline =
                baseline(ROOT.resolve("baseline"));

        Result recovered =
                crashDuringCheckpoint(
                        ROOT.resolve("crash"),
                        baseline.finalState);

        compare(baseline, recovered);

        System.out.println(
                "\nSTAGE 12 COMPLETE:"
                        + " BASELINE PASS"
                        + " | MID-WRITE CRASH RECOVERY PASS");

        System.out.println(
                "Checkpoint files: " + ROOT.toAbsolutePath());

        System.out.println(
                "Recovery duration begins at failure injection"
                        + " and ends after verified replay to event 20.");

        System.out.println(
                "Recovery includes checkpoint integrity checks.");

        System.out.println(
                "Restart duration includes state restoration.");

        System.out.println(
                "Effective throughput includes startup,"
                        + " checkpointing, recovery and shutdown.");

        System.out.println(
                "Worker communication uses process input/output streams.");

        System.out.println(
                "All timings are actual elapsed measurements.");

        System.out.println(
                "Process-crash recovery tested;"
                        + " power-loss durability not established.");
    }
}