package edu.project.stream;

import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

/**
 * Stage 9: Durable multi-input temperature checkpointing
 * with actual JVM termination and recovery.
 */
public class DurableMultiInputRecoveryExperiment {

    static final int PORT_A = 19721;
    static final int PORT_B = 19722;

    static final int BEFORE = 10;
    static final int TOTAL = 20;
    static final int STALL_MS = 300;

    static final List<String> CHANNELS =
            List.of("A", "B");

    static final Path DIR =
            Paths.get("sensor-stage9-checkpoints");

    enum Mode {
        ALIGNED, UNALIGNED
    }

    record Msg(
            String channel,
            String kind,
            int id,
            SensorReading reading) {}

    // ==========================================
    // SENSOR DATA
    // ==========================================

    static SensorReading generateReading(
            String channel, int id) {

        int globalId = channel.equals("A")
                ? id
                : TOTAL + id;

        SensorReading original =
                SensorDataGenerator.generate(globalId);

        return new SensorReading(
                globalId,
                "SENSOR-" + channel,
                original.temperature(),
                original.timestamp());
    }

    static Msg event(String channel, int id) {

        return new Msg(
                channel,
                "EVENT",
                id,
                generateReading(channel, id));
    }

    // ==========================================
    // OPERATOR STATE
    // ==========================================

    static class State {

        final Map<String, TemperatureState> aggregates =
                new LinkedHashMap<>();

        final Map<String, Integer> last =
                new LinkedHashMap<>();

        State() {

            for (String channel : CHANNELS) {

                aggregates.put(
                        channel,
                        new TemperatureState());

                last.put(channel, 0);
            }
        }

        void add(Msg message) {

            String channel = message.channel();

            require(
                    message.id() == last.get(channel) + 1,
                    "Unexpected or duplicate event "
                            + channel + ":" + message.id());

            require(
                    message.reading().equals(
                            generateReading(
                                    channel,
                                    message.id())),
                    "Incorrect sensor payload");

            aggregates.get(channel)
                    .process(message.reading());

            last.put(channel, message.id());
        }

        int count() {

            return last.values()
                    .stream()
                    .mapToInt(Integer::intValue)
                    .sum();
        }

        State copy() {

            State result = new State();

            for (String channel : CHANNELS) {

                result.last.put(
                        channel,
                        last.get(channel));

                result.aggregates.put(
                        channel,
                        TemperatureState.deserialize(
                                aggregates.get(channel)
                                        .serialize()));
            }

            return result;
        }

        String serialize() {

            StringBuilder result =
                    new StringBuilder();

            for (String channel : CHANNELS) {

                result.append(channel)
                        .append("|")
                        .append(last.get(channel))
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

    static State expectedState(int records) {

        State state = new State();

        for (String channel : CHANNELS) {

            for (int id = 1; id <= records; id++) {

                state.add(event(channel, id));
            }
        }

        return state;
    }

    static void require(
            boolean condition,
            String message) {

        if (!condition) {

            throw new IllegalStateException(message);
        }
    }

    static double milliseconds(long nanos) {

        return nanos / 1_000_000.0;
    }

    // ==========================================
    // CHECKPOINT FILE
    // ==========================================

    static Path file(Mode mode) {

        return DIR.resolve(
                mode.name().toLowerCase(Locale.ROOT)
                        + ".bin");
    }

    // ==========================================
    // DURABLE CHECKPOINT CREATION
    // ==========================================

    static void save(
            Mode mode,
            State state,
            List<Msg> channelState) throws Exception {

        Files.createDirectories(DIR);

        Path tmp = DIR.resolve(
                mode.name().toLowerCase(Locale.ROOT)
                        + ".tmp");

        try (
                FileOutputStream stream =
                        new FileOutputStream(tmp.toFile());

                DataOutputStream out =
                        new DataOutputStream(
                                new BufferedOutputStream(stream))) {

            out.writeUTF("SENSOR_STAGE9_V1");

            out.writeUTF(mode.name());

            // Persist operator aggregates and offsets.

            for (String channel : CHANNELS) {

                out.writeUTF(channel);

                out.writeInt(
                        state.last.get(channel));

                out.writeUTF(
                        state.aggregates.get(channel)
                                .serialize());
            }

            // Persist complete in-flight readings.

            out.writeInt(channelState.size());

            for (Msg message : channelState) {

                out.writeUTF(message.channel());

                out.writeInt(message.id());

                out.writeUTF(
                        message.reading().serialize());
            }

            out.flush();

            // Flush checkpoint contents to storage.

            stream.getFD().sync();
        }

        // Publish only the completed checkpoint.

        Files.move(
                tmp,
                file(mode),
                StandardCopyOption.REPLACE_EXISTING,
                StandardCopyOption.ATOMIC_MOVE);
    }

    // ==========================================
    // CHECKPOINT RESTORATION
    // ==========================================

    record Restored(
            State state,
            int operatorRecords,
            int channelRecords) {}

    static Restored restore(Mode mode)
            throws Exception {

        State state = new State();

        int operatorRecords;
        int channelRecords;

        try (
                DataInputStream in =
                        new DataInputStream(
                                new BufferedInputStream(
                                        Files.newInputStream(
                                                file(mode))))) {

            require(
                    in.readUTF().equals(
                            "SENSOR_STAGE9_V1"),
                    "Incorrect checkpoint format");

            require(
                    in.readUTF().equals(mode.name()),
                    "Checkpoint mode mismatch");

            // Restore operator state.

            for (String channel : CHANNELS) {

                require(
                        in.readUTF().equals(channel),
                        "Incorrect channel");

                int offset = in.readInt();

                require(
                        offset >= 0 && offset <= BEFORE,
                        "Invalid checkpoint offset");

                TemperatureState aggregate =
                        TemperatureState.deserialize(
                                in.readUTF());

                require(
                        aggregate.getCount() == offset,
                        "Aggregate count mismatch");

                state.last.put(channel, offset);

                state.aggregates.put(
                        channel,
                        aggregate);
            }

            operatorRecords = state.count();

            // Restore and apply captured channel state.

            channelRecords = in.readInt();

            require(
                    channelRecords >= 0
                            && channelRecords <= BEFORE * 2,
                    "Invalid channel-state count");

            if (mode == Mode.ALIGNED) {

                require(
                        channelRecords == 0,
                        "Aligned checkpoint has channel state");
            }

            for (int i = 0;
                 i < channelRecords;
                 i++) {

                String channel = in.readUTF();

                int id = in.readInt();

                SensorReading reading =
                        SensorReading.deserialize(
                                in.readUTF());

                require(
                        CHANNELS.contains(channel),
                        "Unknown channel");

                require(
                        id >= 1 && id <= BEFORE,
                        "Invalid channel-state event");

                state.add(
                        new Msg(
                                channel,
                                "EVENT",
                                id,
                                reading));
            }

            require(
                    in.read() == -1,
                    "Unexpected trailing checkpoint bytes");
        }

        require(
                state.serialize().equals(
                        expectedState(BEFORE)
                                .serialize()),
                "Restored checkpoint is inconsistent");

        require(
                operatorRecords + channelRecords
                        == BEFORE * 2,
                "Incorrect checkpoint boundary");

        return new Restored(
                state,
                operatorRecords,
                channelRecords);
    }

    // ==========================================
    // MERGE WORKER
    // ==========================================

    static class Worker {

        final Mode mode;

        final BlockingQueue<Msg> queue =
                new LinkedBlockingQueue<>();

        final BlockingQueue<Throwable> errors =
                new LinkedBlockingQueue<>();

        final Set<String> barriers =
                new HashSet<>();

        final List<Msg> channelState =
                new ArrayList<>();

        final List<Msg> buffered =
                new ArrayList<>();

        final State state;

        State snapshot;

        int maxBuffered = 0;

        boolean complete = false;

        Worker(
                Mode mode,
                boolean recovering) throws Exception {

            this.mode = mode;

            if (recovering) {

                long started =
                        System.nanoTime();

                Restored restored =
                        restore(mode);

                state = restored.state();

                double restoreMs =
                        milliseconds(
                                System.nanoTime() - started);

                System.out.printf(
                        Locale.US,
                        "RESTORE_METRICS operator=%d"
                                + " channel=%d total=%d"
                                + " restore_ms=%.3f%n",
                        restored.operatorRecords(),
                        restored.channelRecords(),
                        state.count(),
                        restoreMs);

                state.print(
                        "Restored checkpoint state:");

            } else {

                state = new State();
            }
        }

        // ======================================
        // MESSAGE PROCESSING
        // ======================================

        void handle(Msg message) throws Exception {

            if (message.kind().equals("BARRIER")) {

                require(
                        message.id() == 1,
                        "Invalid checkpoint ID");

                require(
                        barriers.add(message.channel()),
                        "Duplicate barrier");

                if (barriers.size() == 1
                        && mode == Mode.UNALIGNED) {

                    snapshot = state.copy();
                }

                if (barriers.size() == 2) {

                    if (mode == Mode.ALIGNED) {

                        snapshot = state.copy();
                    }

                    require(
                            snapshot != null,
                            "Missing snapshot");

                    // Validate checkpoint consistency
                    // before committing to disk.

                    State reconstructed =
                            snapshot.copy();

                    for (Msg reading : channelState) {

                        reconstructed.add(reading);
                    }

                    require(
                            reconstructed.serialize()
                                    .equals(
                                            expectedState(BEFORE)
                                                    .serialize()),
                            "Inconsistent checkpoint");

                    long writeStarted =
                            System.nanoTime();

                    save(
                            mode,
                            snapshot,
                            channelState);

                    double writeMs =
                            milliseconds(
                                    System.nanoTime()
                                            - writeStarted);

                    complete = true;

                    System.out.printf(
                            Locale.US,
                            "CHECKPOINT_DURABLE mode=%s"
                                    + " operator=%d"
                                    + " channel=%d"
                                    + " buffered=%d"
                                    + " bytes=%d"
                                    + " write_ms=%.3f%n",
                            mode,
                            snapshot.count(),
                            channelState.size(),
                            maxBuffered,
                            Files.size(file(mode)),
                            writeMs);

                    System.out.flush();

                    // Release aligned buffered readings.

                    for (Msg pending : buffered) {

                        state.add(pending);
                    }

                    buffered.clear();
                }

                return;
            }

            require(
                    message.kind().equals("EVENT"),
                    "Unexpected message");

            // Aligned checkpointing.

            if (!complete
                    && mode == Mode.ALIGNED
                    && barriers.contains(
                            message.channel())) {

                buffered.add(message);

                maxBuffered =
                        Math.max(
                                maxBuffered,
                                buffered.size());

                return;
            }

            // Unaligned checkpointing.

            if (!complete
                    && mode == Mode.UNALIGNED
                    && barriers.size() == 1
                    && !barriers.contains(
                            message.channel())) {

                channelState.add(message);
            }

            state.add(message);
        }

        // ======================================
        // TCP INPUT READER
        // ======================================

        void read(
                Socket socket,
                String expectedChannel) {

            try (
                    socket;

                    BufferedReader in =
                            new BufferedReader(
                                    new InputStreamReader(
                                            socket.getInputStream()))) {

                socket.setSoTimeout(10000);

                require(
                        ("HELLO " + expectedChannel)
                                .equals(in.readLine()),
                        "Handshake failed");

                String line;

                while ((line = in.readLine()) != null) {

                    if (line.equals("END")) {

                        queue.put(
                                new Msg(
                                        expectedChannel,
                                        "END",
                                        0,
                                        null));

                        return;
                    }

                    String[] parts =
                            line.split(" ", 3);

                    if (parts.length == 3
                            && parts[0].equals("EVENT")) {

                        int id =
                                Integer.parseInt(parts[1]);

                        SensorReading reading =
                                SensorReading.deserialize(
                                        parts[2]);

                        queue.put(
                                new Msg(
                                        expectedChannel,
                                        "EVENT",
                                        id,
                                        reading));

                    } else if (
                            parts.length == 2
                                    && parts[0].equals("BARRIER")) {

                        queue.put(
                                new Msg(
                                        expectedChannel,
                                        "BARRIER",
                                        Integer.parseInt(parts[1]),
                                        null));

                    } else {

                        throw new IOException(
                                "Bad TCP frame: " + line);
                    }
                }

                throw new EOFException(
                        "Input closed without END");

            } catch (Throwable e) {

                errors.add(e);
            }
        }

        // ======================================
        // WORKER SERVER
        // ======================================

        void serve(boolean recovering)
                throws Exception {

            ExecutorService readers =
                    Executors.newFixedThreadPool(2);

            try (
                    ServerSocket a = new ServerSocket();
                    ServerSocket b = new ServerSocket()) {

                a.setReuseAddress(true);
                b.setReuseAddress(true);

                a.bind(
                        new InetSocketAddress(
                                InetAddress.getLoopbackAddress(),
                                PORT_A));

                b.bind(
                        new InetSocketAddress(
                                InetAddress.getLoopbackAddress(),
                                PORT_B));

                a.setSoTimeout(10000);
                b.setSoTimeout(10000);

                System.out.println(
                        "READY " + mode + " "
                                + (recovering
                                ? "RECOVER"
                                : "INITIAL"));

                System.out.flush();

                try (
                        Socket sa = a.accept();
                        Socket sb = b.accept()) {

                    readers.submit(
                            () -> read(sa, "A"));

                    readers.submit(
                            () -> read(sb, "B"));

                    Set<String> ended =
                            new HashSet<>();

                    int replayed = 0;

                    long deadline =
                            System.nanoTime()
                                    + TimeUnit.SECONDS.toNanos(15);

                    while (ended.size() < 2
                            && System.nanoTime() < deadline) {

                        Throwable error =
                                errors.peek();

                        if (error != null) {

                            throw new IOException(
                                    "Reader failed",
                                    error);
                        }

                        Msg message =
                                queue.poll(
                                        100,
                                        TimeUnit.MILLISECONDS);

                        if (message == null) {

                            continue;
                        }

                        require(
                                !ended.contains(
                                        message.channel()),
                                "Message after END");

                        if (message.kind().equals("END")) {

                            ended.add(message.channel());

                        } else if (!recovering) {

                            handle(message);

                        } else {

                            require(
                                    message.kind().equals("EVENT"),
                                    "Recovery accepts events only");

                            state.add(message);

                            replayed++;
                        }
                    }

                    require(
                            ended.size() == 2,
                            "Timed out receiving streams");

                    require(
                            errors.isEmpty(),
                            "TCP reader error");

                    if (recovering) {

                        require(
                                state.serialize()
                                        .equals(
                                                expectedState(TOTAL)
                                                        .serialize()),
                                "Final recovered state incorrect");

                        require(
                                replayed == 20,
                                "Incorrect replay count");

                        state.print(
                                "Final recovered sensor state:");

                        System.out.println(
                                "RECOVERY_PASS total="
                                        + state.count()
                                        + " restored_checkpoint=20"
                                        + " replayed_post_checkpoint="
                                        + replayed);

                    } else {

                        require(
                                complete,
                                "Checkpoint not created");

                        require(
                                state.last.get("A") == TOTAL
                                        && state.last.get("B") == BEFORE,
                                "Unexpected pre-crash progress");

                        state.print(
                                "Live state before crash:");

                        System.out.println(
                                "CRASH_READY total="
                                        + state.count());
                    }

                    System.out.flush();
                }

            } finally {

                readers.shutdownNow();

                readers.awaitTermination(
                        2,
                        TimeUnit.SECONDS);
            }

            // Keep initial JVM alive until the
            // coordinator forcibly terminates it.

            if (!recovering) {

                new CountDownLatch(1).await();
            }
        }
    }

    // ==========================================
    // SOURCE THREAD
    // ==========================================

    static void send(
            int port,
            String channel,
            boolean recovering,
            CountDownLatch start,
            BlockingQueue<Throwable> errors) {

        try (
                Socket socket =
                        new Socket(
                                InetAddress.getLoopbackAddress(),
                                port);

                PrintWriter out =
                        new PrintWriter(
                                socket.getOutputStream(),
                                true)) {

            socket.setTcpNoDelay(true);

            out.println("HELLO " + channel);

            start.await();

            if (!recovering) {

                for (int id = 1;
                     id <= BEFORE;
                     id++) {

                    sendEvent(out, channel, id);

                    Thread.sleep(3);

                    if (channel.equals("B")
                            && id == 5) {

                        Thread.sleep(STALL_MS);
                    }
                }

                out.println("BARRIER 1");

                // Source A continues after its barrier.
                // These readings will be replayed
                // following the worker crash.

                if (channel.equals("A")) {

                    for (int id = BEFORE + 1;
                         id <= TOTAL;
                         id++) {

                        sendEvent(out, channel, id);

                        Thread.sleep(3);
                    }
                }

            } else {

                // Both sources resume from the
                // durable checkpoint boundary.

                for (int id = BEFORE + 1;
                     id <= TOTAL;
                     id++) {

                    sendEvent(out, channel, id);

                    Thread.sleep(3);
                }
            }

            out.println("END");

            if (out.checkError()) {

                throw new IOException(
                        "Source write failed");
            }

        } catch (Throwable error) {

            errors.add(error);
        }
    }

    static void sendEvent(
            PrintWriter out,
            String channel,
            int id) {

        SensorReading reading =
                generateReading(channel, id);

        out.println(
                "EVENT " + id + " "
                        + reading.serialize());
    }

    // ==========================================
    // CHILD JVM MANAGEMENT
    // ==========================================

    static class Child implements AutoCloseable {

        final Process process;

        final BlockingQueue<String> lines =
                new LinkedBlockingQueue<>();

        Child(
                Mode mode,
                boolean recovering) throws Exception {

            String java = Paths.get(
                    System.getProperty("java.home"),
                    "bin",
                    "java").toString();

            process = new ProcessBuilder(
                    java,
                    "-cp",
                    System.getProperty("java.class.path"),
                    DurableMultiInputRecoveryExperiment
                            .class.getName(),
                    "worker",
                    mode.name(),
                    recovering
                            ? "recover"
                            : "initial")
                    .redirectErrorStream(true)
                    .start();

            Thread readerThread =
                    new Thread(() -> {

                        try (
                                BufferedReader reader =
                                        new BufferedReader(
                                                new InputStreamReader(
                                                        process.getInputStream()))) {

                            String line;

                            while ((line =
                                    reader.readLine()) != null) {

                                lines.add(line);
                            }

                        } catch (IOException e) {

                            lines.add("ERROR " + e);

                        } finally {

                            lines.add("CHILD_OUTPUT_CLOSED");
                        }

                    }, "child-output");

            readerThread.setDaemon(true);

            readerThread.start();
        }

        String await(String prefix)
                throws Exception {

            long deadline =
                    System.nanoTime()
                            + TimeUnit.SECONDS.toNanos(15);

            while (System.nanoTime() < deadline) {

                String line =
                        lines.poll(
                                100,
                                TimeUnit.MILLISECONDS);

                if (line == null) {

                    continue;
                }

                if (line.startsWith(prefix)) {

                    System.out.println(
                            "  " + line);

                    return line;
                }

                if (line.startsWith("ERROR")
                        || line.equals(
                                "CHILD_OUTPUT_CLOSED")) {

                    throw new IOException(
                            "Worker failed while waiting for "
                                    + prefix);
                }

                System.out.println(
                        "  worker: " + line);
            }

            throw new TimeoutException(
                    "Waiting for " + prefix);
        }

        @Override
        public void close() throws Exception {

            if (process.isAlive()) {

                process.destroyForcibly();
            }

            process.waitFor(
                    5,
                    TimeUnit.SECONDS);
        }
    }

    // ==========================================
    // RUN SOURCE PHASE
    // ==========================================

    static void phase(boolean recovering)
            throws Exception {

        ExecutorService pool =
                Executors.newFixedThreadPool(2);

        BlockingQueue<Throwable> errors =
                new LinkedBlockingQueue<>();

        CountDownLatch start =
                new CountDownLatch(1);

        try {

            Future<?> a =
                    pool.submit(
                            () -> send(
                                    PORT_A,
                                    "A",
                                    recovering,
                                    start,
                                    errors));

            Future<?> b =
                    pool.submit(
                            () -> send(
                                    PORT_B,
                                    "B",
                                    recovering,
                                    start,
                                    errors));

            start.countDown();

            a.get(10, TimeUnit.SECONDS);
            b.get(10, TimeUnit.SECONDS);

            require(
                    errors.isEmpty(),
                    "Source error: " + errors.peek());

        } finally {

            start.countDown();

            pool.shutdownNow();

            pool.awaitTermination(
                    2,
                    TimeUnit.SECONDS);
        }
    }

    // ==========================================
    // METRIC EXTRACTION
    // ==========================================

    static double metric(
            String line,
            String name) {

        for (String token : line.split(" ")) {

            if (token.startsWith(name + "=")) {

                return Double.parseDouble(
                        token.substring(
                                name.length() + 1));
            }
        }

        throw new IllegalArgumentException(
                "Missing metric: " + name);
    }

    static class Result {

        Mode mode;

        int operatorRecords;
        int channelRecords;
        int buffered;
        int replayed;

        long checkpointBytes;

        double checkpointWriteMs;
        double restoreMs;
        double terminationMs;
        double restartMs;
        double replayMs;
        double recoveryMs;

        boolean pass;
    }

    // ==========================================
    // CRASH AND RECOVERY EXPERIMENT
    // ==========================================

    static Result experiment(Mode mode)
            throws Exception {

        Files.createDirectories(DIR);

        Files.deleteIfExists(file(mode));

        System.out.println(
                "\n========== " + mode + " ==========");

        Result result = new Result();

        result.mode = mode;

        long recoveryStarted;

        // ======================================
        // INITIAL EXECUTION
        // ======================================

        try (Child initial =
                     new Child(mode, false)) {

            initial.await("READY ");

            phase(false);

            String checkpoint =
                    initial.await(
                            "CHECKPOINT_DURABLE");

            result.operatorRecords =
                    (int) metric(
                            checkpoint, "operator");

            result.channelRecords =
                    (int) metric(
                            checkpoint, "channel");

            result.buffered =
                    (int) metric(
                            checkpoint, "buffered");

            result.checkpointWriteMs =
                    metric(
                            checkpoint, "write_ms");

            result.checkpointBytes =
                    Files.size(file(mode));

            require(
                    result.checkpointBytes > 0,
                    "Checkpoint missing on disk");

            String crashReady =
                    initial.await("CRASH_READY");

            require(
                    metric(crashReady, "total") == 30,
                    "Unexpected pre-crash progress");

            require(
                    initial.process.isAlive(),
                    "Worker exited before failure injection");

            System.out.println(
                    "KILLING MERGE WORKER JVM");

            recoveryStarted =
                    System.nanoTime();

            initial.process.destroyForcibly();

            require(
                    initial.process.waitFor(
                            5,
                            TimeUnit.SECONDS),
                    "Could not terminate worker");

            require(
                    initial.process.exitValue() != 0,
                    "Expected abnormal process termination");

            result.terminationMs =
                    milliseconds(
                            System.nanoTime()
                                    - recoveryStarted);

            System.out.println(
                    "Worker terminated"
                            + " | Exit code: "
                            + initial.process.exitValue());
        }

        // ======================================
        // RESTART AND RESTORE
        // ======================================

        long restartStarted =
                System.nanoTime();

        try (Child recovered =
                     new Child(mode, true)) {

            String restoreMetrics =
                    recovered.await(
                            "RESTORE_METRICS");

            result.restoreMs =
                    metric(
                            restoreMetrics,
                            "restore_ms");

            require(
                    metric(restoreMetrics, "total") == 20,
                    "Incorrect restored progress");

            recovered.await("READY ");

            result.restartMs =
                    milliseconds(
                            System.nanoTime()
                                    - restartStarted);

            // ==================================
            // REPLAY POST-CHECKPOINT READINGS
            // ==================================

            long replayStarted =
                    System.nanoTime();

            phase(true);

            String recovery =
                    recovered.await("RECOVERY_PASS");

            result.replayed =
                    (int) metric(
                            recovery,
                            "replayed_post_checkpoint");

            require(
                    metric(recovery, "total") == 40,
                    "Incorrect recovered reading count");

            result.replayMs =
                    milliseconds(
                            System.nanoTime()
                                    - replayStarted);

            require(
                    recovered.process.waitFor(
                            5,
                            TimeUnit.SECONDS)
                            && recovered.process.exitValue() == 0,
                    "Recovered worker failed");
        }

        result.recoveryMs =
                milliseconds(
                        System.nanoTime()
                                - recoveryStarted);

        require(
                result.operatorRecords
                        + result.channelRecords == 20,
                "Invalid checkpoint record count");

        require(
                result.replayed == 20,
                "Invalid replay count");

        result.pass = true;

        System.out.println(
                mode + " RESULT: PASS");

        return result;
    }

    // ==========================================
    // RESULTS TABLE
    // ==========================================

    static void printDouble(
            String label,
            double a,
            double b) {

        System.out.printf(
                Locale.US,
                "%-36s %12.3f %12.3f%n",
                label,
                a,
                b);
    }

    static void printInt(
            String label,
            long a,
            long b) {

        System.out.printf(
                "%-36s %12d %12d%n",
                label,
                a,
                b);
    }

    static void compare(Result a, Result b) {

        System.out.println(
                "\n================ DURABLE RECOVERY COMPARISON ================");

        System.out.printf(
                "%-36s %12s %12s%n",
                "Metric",
                "ALIGNED",
                "UNALIGNED");

        printInt(
                "Operator snapshot records",
                a.operatorRecords,
                b.operatorRecords);

        printInt(
                "Channel-state records",
                a.channelRecords,
                b.channelRecords);

        printInt(
                "Max buffered readings",
                a.buffered,
                b.buffered);

        printInt(
                "Checkpoint file bytes",
                a.checkpointBytes,
                b.checkpointBytes);

        printDouble(
                "Checkpoint write time (ms)",
                a.checkpointWriteMs,
                b.checkpointWriteMs);

        printDouble(
                "Worker termination (ms)",
                a.terminationMs,
                b.terminationMs);

        printDouble(
                "State restoration (ms)",
                a.restoreMs,
                b.restoreMs);

        printDouble(
                "Restart to READY (ms)",
                a.restartMs,
                b.restartMs);

        printDouble(
                "Replay phase (ms)",
                a.replayMs,
                b.replayMs);

        printDouble(
                "Total recovery duration (ms)",
                a.recoveryMs,
                b.recoveryMs);

        printInt(
                "Post-checkpoint readings replayed",
                a.replayed,
                b.replayed);

        printInt(
                "Previously processed readings replayed",
                10,
                10);

        printInt(
                "Final readings processed",
                40,
                40);

        System.out.printf(
                "%-36s %12s %12s%n",
                "Correctness",
                a.pass ? "PASS" : "FAIL",
                b.pass ? "PASS" : "FAIL");
    }

    // ==========================================
    // MAIN
    // ==========================================

    public static void main(String[] args)
            throws Exception {

        if (args.length == 3
                && args[0].equals("worker")) {

            boolean recovering =
                    args[2].equals("recover");

            new Worker(
                    Mode.valueOf(args[1]),
                    recovering)
                    .serve(recovering);

            return;
        }

        System.out.println(
                "STAGE 9: DURABLE SENSOR CHECKPOINT"
                        + " AND JVM CRASH RECOVERY");

        System.out.println(
                "Two input channels");

        System.out.println(
                "20 readings per channel");

        System.out.println(
                "Checkpoint after 10 readings per channel");

        System.out.println(
                "Source B stall: 300 ms");

        System.out.println(
                "Failure: forced merge worker termination");

        Result aligned =
                experiment(Mode.ALIGNED);

        Result unaligned =
                experiment(Mode.UNALIGNED);

        compare(aligned, unaligned);

        System.out.println(
                "\nSTAGE 9 COMPLETE:"
                        + " ALIGNED PASS | UNALIGNED PASS");

        System.out.println(
                "Checkpoint files: "
                        + DIR.toAbsolutePath());

        System.out.println(
                "Checkpoint write time includes file"
                        + " serialization, sync and atomic rename.");

        System.out.println(
                "Restart time includes state restoration;"
                        + " do not add restoration time again.");

        System.out.println(
                "Replay phase includes TCP connection,"
                        + " source pacing and final verification.");

        System.out.println(
                "Total recovery includes worker termination,"
                        + " restart, replay and recovered worker exit.");

        System.out.println(
                "All timings are actual elapsed measurements.");
    }
}