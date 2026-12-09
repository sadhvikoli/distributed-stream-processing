
package edu.project.stream;

import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

public class CheckpointCoordinator {

    private enum Mode {
        MANUAL, FIXED, ADAPTIVE
    }

    private static final List<String> WORKERS = List.of(
            "Worker-1", "Worker-2", "Worker-3");

    private static final Set<String> PARTICIPANTS = Set.of(
            "Worker-1", "Worker-2", "Worker-3", "Source");

    private static final int FIXED_INTERVAL = 10;
    private static final int MIN_INTERVAL = 5;
    private static final int MAX_INTERVAL = 20;

    private static final long TIMEOUT_MS = 30000;

    private record Message(String sender, String body) {}

    private final Mode mode;
    private final int totalEvents;
    private final long delayMs;
    private final NavigableSet<Integer> failures;

    private final Path directory;
    private final CheckpointStore store;

    private final Map<String, Process> processes =
            new LinkedHashMap<>();

    private final Map<String, Socket> sockets =
            new HashMap<>();

    private final Map<String, PrintWriter> writers =
            new HashMap<>();

    private final BlockingQueue<Message> messages =
            new LinkedBlockingQueue<>();

    private final BufferedReader console =
            new BufferedReader(new InputStreamReader(System.in));

    private ServerSocket server;

    private long nextCheckpointId = 0;

    private int currentOffset = 0;
    private int interval = FIXED_INTERVAL;
    private int stableCheckpoints = 0;

    private int completedCheckpoints = 0;
    private int workerCrashes = 0;
    private int replayedEvents = 0;

    private long totalCheckpointBytes = 0;

    private double totalCheckpointMs = 0;
    private double totalRecoveryMs = 0;
    private double totalRestartMs = 0;
    private double totalReplayMs = 0;

    public CheckpointCoordinator(
            Mode mode,
            int totalEvents,
            long delayMs,
            NavigableSet<Integer> failures
    ) throws IOException {

        this.mode = mode;
        this.totalEvents = totalEvents;
        this.delayMs = delayMs;
        this.failures = new TreeSet<>(failures);

        Path root = Path.of("integrated-checkpoints");
        Files.createDirectories(root);

        directory = Files.createTempDirectory(
                root,
                mode.name().toLowerCase(Locale.ROOT) + "-"
        );

        store = new CheckpointStore(directory);
    }

    private static double elapsedMs(long start) {
        return (System.nanoTime() - start) / 1_000_000.0;
    }

    // ==================== PROCESS MANAGEMENT ====================

    private void launch(
            String name,
            String className,
            String... arguments
    ) throws IOException {

        List<String> command = new ArrayList<>();

        command.add(Path.of(
                System.getProperty("java.home"),
                "bin",
                "java"
        ).toString());

        command.add("-cp");
        command.add(System.getProperty("java.class.path"));

        command.add("edu.project.stream." + className);

        command.addAll(Arrays.asList(arguments));

        ProcessBuilder builder = new ProcessBuilder(command);

        builder.redirectErrorStream(true);

        builder.redirectOutput(
                ProcessBuilder.Redirect.appendTo(
                        directory.resolve(name + ".log").toFile()
                )
        );

        processes.put(name, builder.start());
    }

    private void register(String expected, int offset)
            throws Exception {

        Socket socket = server.accept();

        try {

            socket.setSoTimeout((int) TIMEOUT_MS);
            socket.setTcpNoDelay(true);

            BufferedReader reader = new BufferedReader(
                    new InputStreamReader(socket.getInputStream()));

            PrintWriter writer = new PrintWriter(
                    socket.getOutputStream(), true);

            String hello = reader.readLine();

            if (!("HELLO " + expected).equals(hello)) {
                throw new IOException(
                        "Unexpected participant: " + hello);
            }

            String ready = reader.readLine();

            if (!("READY " + offset).equals(ready)) {
                throw new IOException(
                        expected + " invalid READY: " + ready);
            }

            socket.setSoTimeout(0);

            sockets.put(expected, socket);
            writers.put(expected, writer);

            Thread listener = new Thread(() -> {

                try {

                    String line;

                    while ((line = reader.readLine()) != null) {
                        messages.offer(new Message(expected, line));
                    }

                } catch (IOException ignored) {

                } finally {
                    messages.offer(
                            new Message(expected, "DISCONNECTED"));
                }

            });

            listener.setDaemon(true);
            listener.start();

            listeners.add(listener);

            System.out.println(
                    expected + " READY at offset " + offset);

        } catch (Exception e) {
            socket.close();
            throw e;
        }
    }

    private final List<Thread> listeners = new ArrayList<>();

    private void startCluster(long checkpointId, int offset)
            throws Exception {

        messages.clear();

        String checkpoint = Long.toString(checkpointId);
        String storage = directory.toAbsolutePath().toString();

        launch(
                "Worker-3", "Worker",
                "Worker-3", "5052", "none",
                checkpoint, storage
        );

        register("Worker-3", offset);

        launch(
                "Worker-2", "Worker",
                "Worker-2", "5051", "5052",
                checkpoint, storage
        );

        register("Worker-2", offset);

        launch(
                "Worker-1", "Worker",
                "Worker-1", "5050", "5051",
                checkpoint, storage
        );

        register("Worker-1", offset);

        launch(
                "Source", "Source",
                Integer.toString(totalEvents),
                Long.toString(delayMs),
                Integer.toString(offset)
        );

        register("Source", offset);

        currentOffset = offset;
    }

    private void stopCluster() throws InterruptedException {

        for (Process process : processes.values()) {
            if (process.isAlive()) {
                process.destroyForcibly();
            }
        }

        for (Process process : processes.values()) {
            if (!process.waitFor(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException(
                        "Child process failed to terminate");
            }
        }

        for (Socket socket : sockets.values()) {
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }

        for (Thread listener : listeners) {
            listener.join(5000);

            if (listener.isAlive()) {
                throw new IllegalStateException(
                        "Connection listener failed to terminate");
            }
        }

        processes.clear();
        sockets.clear();
        writers.clear();
        listeners.clear();
        messages.clear();
    }

    // ==================== COMMUNICATION ====================

    private void send(String participant, String command)
            throws IOException {

        PrintWriter writer = writers.get(participant);

        if (writer == null) {
            throw new IOException(
                    participant + " is not connected");
        }

        writer.println(command);

        if (writer.checkError()) {
            throw new IOException(
                    "Command failed: " + command);
        }
    }

    private Message receive(long deadline)
            throws Exception {

        long remaining = deadline - System.nanoTime();

        if (remaining <= 0) {
            throw new IOException("Operation timed out");
        }

        Message message = messages.poll(
                remaining, TimeUnit.NANOSECONDS);

        if (message == null) {
            throw new IOException("Operation timed out");
        }

        if (message.body().equals("DISCONNECTED")) {
            throw new IOException(
                    message.sender() + " disconnected unexpectedly");
        }

        return message;
    }

    private long deadline(long extraMs) {

        return System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(
                        TIMEOUT_MS + extraMs);
    }

    // ==================== STREAM PROCESSING ====================

    private void processUntil(int target) throws Exception {

        if (target < currentOffset || target > totalEvents) {
            throw new IllegalArgumentException(
                    "Invalid target offset");
        }

        if (target == currentOffset) {
            return;
        }

        send("Source", "SEND " + target);

        boolean sourceFinished = false;
        boolean pipelineFinished = false;

        long end = deadline(
                (target - currentOffset) * delayMs);

        while (!sourceFinished || !pipelineFinished) {

            Message message = receive(end);

            String[] parts = message.body().split(" ");

            if (message.sender().equals("Source")
                    && parts[0].equals("SENT")) {

                if (Integer.parseInt(parts[1]) != target) {
                    throw new IOException("Source offset mismatch");
                }

                sourceFinished = true;

            } else if (message.sender().equals("Worker-3")
                    && parts[0].equals("PROGRESS")) {

                int progress = Integer.parseInt(parts[1]);

                if (progress > target) {
                    throw new IOException(
                            "Pipeline exceeded target");
                }

                if (progress == target) {
                    pipelineFinished = true;
                }

            } else {
                throw new IOException(
                        "Unexpected message: " + message);
            }
        }

        currentOffset = target;
    }

    // ==================== GLOBAL CHECKPOINT ====================

    private void checkpoint() throws Exception {

        long checkpointId = ++nextCheckpointId;
        long start = System.nanoTime();

        Set<String> acknowledged = new HashSet<>();

        boolean barrierSent = false;

        send("Source", "CHECKPOINT " + checkpointId);

        long end = deadline(0);

        while (!barrierSent
                || !acknowledged.containsAll(WORKERS)) {

            Message message = receive(end);

            String[] parts = message.body().split(" ");

            if (message.sender().equals("Source")
                    && parts[0].equals("BARRIER_SENT")) {

                if (Long.parseLong(parts[1]) != checkpointId
                        || Integer.parseInt(parts[2]) != currentOffset) {

                    throw new IOException(
                            "Source barrier mismatch");
                }

                barrierSent = true;

            } else if (WORKERS.contains(message.sender())
                    && parts[0].equals("ACK")) {

                long receivedId = Long.parseLong(parts[1]);
                long receivedOffset = Long.parseLong(parts[2]);
                long bytes = Long.parseLong(parts[3]);

                if (receivedId != checkpointId
                        || receivedOffset != currentOffset
                        || bytes <= 0) {

                    throw new IOException(
                            "Invalid checkpoint acknowledgment");
                }

                acknowledged.add(message.sender());

            } else {
                throw new IOException(
                        "Unexpected checkpoint message: " + message);
            }
        }

        long bytes = store.commitGlobal(
                checkpointId, currentOffset);

        double duration = elapsedMs(start);

        completedCheckpoints++;
        totalCheckpointBytes += bytes;
        totalCheckpointMs += duration;

        System.out.printf(
                Locale.ROOT,
                "CHECKPOINT %d COMMITTED | offset=%d"
                        + " | interval=%d | bytes=%d"
                        + " | duration=%.3f ms%n",
                checkpointId,
                currentOffset,
                interval,
                bytes,
                duration
        );

        if (mode == Mode.ADAPTIVE) {

            stableCheckpoints++;

            if (stableCheckpoints >= 3) {

                int previous = interval;

                interval = Math.min(
                        interval + 2, MAX_INTERVAL);

                stableCheckpoints = 0;

                if (interval != previous) {
                    System.out.println(
                            "ADAPTIVE interval increased: "
                                    + previous + " -> " + interval);
                }
            }
        }
    }

    // ==================== FAILURE AND RECOVERY ====================

    private void recover(int failedOffset) throws Exception {

        long recoveryStart = System.nanoTime();

        System.out.println(
                "\nINJECTING Worker-2 crash at event "
                        + failedOffset);

        Process failedWorker = processes.get("Worker-2");

        failedWorker.destroyForcibly();

        if (!failedWorker.waitFor(5, TimeUnit.SECONDS)) {
            throw new IOException("Worker termination timed out");
        }

        workerCrashes++;

        CheckpointStore.GlobalCheckpoint global =
                store.latestGlobal();

        int restoredOffset =
                Math.toIntExact(global.lastEventId());

        int replayCount = failedOffset - restoredOffset;

        if (replayCount < 0) {
            throw new IOException("Invalid recovery offset");
        }

        System.out.println(
                "Restoring checkpoint " + global.checkpointId()
                        + " at event " + restoredOffset);

        stopCluster();

        long restartStart = System.nanoTime();

        startCluster(global.checkpointId(), restoredOffset);

        double restartMs = elapsedMs(restartStart);

        long replayStart = System.nanoTime();

        processUntil(failedOffset);

        double replayMs = elapsedMs(replayStart);
        double recoveryMs = elapsedMs(recoveryStart);

        replayedEvents += replayCount;

        totalRestartMs += restartMs;
        totalReplayMs += replayMs;
        totalRecoveryMs += recoveryMs;

        System.out.printf(
                Locale.ROOT,
                "RECOVERY COMPLETE | replayed=%d"
                        + " | restart=%.3f ms"
                        + " | replay=%.3f ms"
                        + " | recovery=%.3f ms%n",
                replayCount,
                restartMs,
                replayMs,
                recoveryMs
        );

        if (mode == Mode.ADAPTIVE) {

            int previous = interval;

            interval = replayCount >= 5
                    ? MIN_INTERVAL
                    : Math.max(interval - 2, MIN_INTERVAL);

            stableCheckpoints = 0;

            System.out.println(
                    "ADAPTIVE interval after failure: "
                            + previous + " -> " + interval);
        }
    }

    // ==================== AUTOMATIC SCHEDULING ====================

    private void runAutomatic() throws Exception {

        int nextCheckpoint = Math.min(interval, totalEvents);

        while (currentOffset < totalEvents) {

            Integer nextFailure = failures.isEmpty()
                    ? null : failures.first();

            if (nextFailure != null
                    && nextFailure <= nextCheckpoint) {

                processUntil(nextFailure);

                failures.remove(nextFailure);

                recover(nextFailure);

                if (mode == Mode.ADAPTIVE) {

                    nextCheckpoint = (int) Math.min(
                            (long) currentOffset + interval,
                            totalEvents);
                }

                // Fixed mode retains its original schedule.
                if (currentOffset == nextCheckpoint) {

                    checkpoint();

                    nextCheckpoint = (int) Math.min(
                            (long) currentOffset + interval,
                            totalEvents);
                }

            } else {

                processUntil(nextCheckpoint);

                checkpoint();

                nextCheckpoint = (int) Math.min(
                        (long) currentOffset + interval,
                        totalEvents);
            }
        }

        // Both policies must finish with a committed final state.
        if (store.latestGlobal().lastEventId() != totalEvents) {
            checkpoint();
        }
    }

    // ==================== MANUAL SCHEDULING ====================

    private void runManual() throws Exception {

        System.out.println("\nManual checkpoint mode");
        System.out.println("Commands:");
        System.out.println("  send <offset>");
        System.out.println("  checkpoint");
        System.out.println("  finish");

        while (true) {

            System.out.print("coordinator> ");

            String command = console.readLine();

            if (command == null) {
                throw new EOFException("Console disconnected");
            }

            command = command.trim();

            if (command.startsWith("send ")) {

                int target = Integer.parseInt(
                        command.substring(5));

                processUntil(target);

                System.out.println(
                        "Pipeline processed through " + currentOffset);

            } else if (command.equals("checkpoint")) {

                checkpoint();

            } else if (command.equals("finish")) {

                processUntil(totalEvents);

                if (store.latestGlobal().lastEventId() != totalEvents) {
                    checkpoint();
                }

                return;

            } else {
                System.out.println("Unknown command");
            }
        }
    }

    // ==================== CORRECTNESS VERIFICATION ====================

    private void verifyFinalState() throws Exception {

        TemperatureState expected = new TemperatureState();

        for (int i = 1; i <= totalEvents; i++) {
            expected.process(SensorDataGenerator.generate(i));
        }

        String expectedState = expected.serialize();

        send("Source", "END");

        Set<String> verified = new HashSet<>();

        long end = deadline(0);

        while (!verified.containsAll(WORKERS)) {

            Message message = receive(end);

            String[] parts = message.body().split(" ", 3);

            if (!WORKERS.contains(message.sender())
                    || !parts[0].equals("FINAL")
                    || parts.length != 3) {

                throw new IOException(
                        "Unexpected final message: " + message);
            }

            int offset = Integer.parseInt(parts[1]);

            if (offset != totalEvents
                    || !expectedState.equals(parts[2])) {

                throw new IllegalStateException(
                        message.sender() + " final state mismatch");
            }

            verified.add(message.sender());

            System.out.println(
                    message.sender() + " correctness: PASS");
        }

        CheckpointStore.GlobalCheckpoint global =
                store.latestGlobal();

        if (global.lastEventId() != totalEvents) {
            throw new IllegalStateException(
                    "Final checkpoint offset mismatch");
        }

        for (String worker : WORKERS) {

            CheckpointStore.WorkerSnapshot snapshot =
                    store.restoreWorker(
                            worker, global.checkpointId());

            if (snapshot.lastEventId() != totalEvents
                    || !snapshot.state().serialize()
                            .equals(expectedState)) {

                throw new IllegalStateException(
                        "Final stored state mismatch: " + worker);
            }
        }

        System.out.println("Expected final state: " + expected);
        System.out.println("Final durable state: PASS");
    }

    // ==================== EXPERIMENT RESULTS ====================

    private void printResults(double elapsed) {

        System.out.println(
                "\n========== INTEGRATED RESULTS ==========");

        System.out.println("Mode: " + mode);
        System.out.println("Total events: " + totalEvents);
        System.out.println(
                "Completed checkpoints: " + completedCheckpoints);
        System.out.println("Worker crashes: " + workerCrashes);
        System.out.println("Events replayed: " + replayedEvents);
        System.out.println("Final interval: " + interval);

        System.out.printf(
                Locale.ROOT,
                "Average checkpoint duration: %.3f ms%n",
                completedCheckpoints == 0 ? 0
                        : totalCheckpointMs / completedCheckpoints);

        System.out.printf(
                Locale.ROOT,
                "Total checkpoint duration: %.3f ms%n",
                totalCheckpointMs);

        System.out.println(
                "Total checkpoint bytes: " + totalCheckpointBytes);

        System.out.printf(
                Locale.ROOT,
                "Total restart duration: %.3f ms%n",
                totalRestartMs);

        System.out.printf(
                Locale.ROOT,
                "Total replay duration: %.3f ms%n",
                totalReplayMs);

        System.out.printf(
                Locale.ROOT,
                "Total recovery duration: %.3f ms%n",
                totalRecoveryMs);

        System.out.printf(
                Locale.ROOT,
                "Total elapsed time: %.3f ms%n",
                elapsed);

        System.out.printf(
                Locale.ROOT,
                "Effective throughput: %.3f events/sec%n",
                totalEvents * 1000.0 / elapsed);

        System.out.println("Correctness: PASS");

        System.out.println(
                "Output directory: " + directory.toAbsolutePath());
    }

    // ==================== EXPERIMENT EXECUTION ====================

    private void run() throws Exception {

        try (ServerSocket socket = new ServerSocket()) {

            server = socket;

            server.setReuseAddress(true);

            server.bind(new InetSocketAddress(
                    "localhost", 6060));

            server.setSoTimeout((int) TIMEOUT_MS);

            System.out.println("Mode: " + mode);
            System.out.println("Total events: " + totalEvents);
            System.out.println("Injected failures: " + failures);
            System.out.println("Storage: " + directory);

            try {

                long start = System.nanoTime();

                startCluster(0, 0);

                if (mode == Mode.MANUAL) {
                    runManual();
                } else {
                    runAutomatic();
                }

                verifyFinalState();

                double elapsed = elapsedMs(start);

                printResults(elapsed);

            } finally {
                stopCluster();
            }
        }
    }

    // ==================== MAIN ====================

    public static void main(String[] args) throws Exception {

        if (args.length > 4) {
            throw new IllegalArgumentException(
                    "Usage: CheckpointCoordinator "
                            + "[MANUAL|FIXED|ADAPTIVE] "
                            + "[events] [delayMs] [failureOffsets|none]");
        }

        Mode mode = args.length >= 1
                ? Mode.valueOf(args[0].toUpperCase(Locale.ROOT))
                : Mode.FIXED;

        int events = args.length >= 2
                ? Integer.parseInt(args[1])
                : 1000;

        long delay = args.length >= 3
                ? Long.parseLong(args[2])
                : 0;

        if (events <= 0 || delay < 0) {
            throw new IllegalArgumentException(
                    "Invalid workload configuration");
        }

        String failureArgument = args.length >= 4
                ? args[3]
                : "none";

        NavigableSet<Integer> failures = new TreeSet<>();

        if (!failureArgument.equalsIgnoreCase("none")) {

            for (String value : failureArgument.split(",")) {

                int offset = Integer.parseInt(value.trim());

                if (offset <= 0 || offset >= events) {
                    throw new IllegalArgumentException(
                            "Invalid failure offset: " + offset);
                }

                failures.add(offset);
            }
        }

        if (mode == Mode.MANUAL && !failures.isEmpty()) {
            throw new IllegalArgumentException(
                    "Use automatic mode for failure injection");
        }

        CheckpointCoordinator coordinator =
                new CheckpointCoordinator(
                        mode, events, delay, failures);

        coordinator.run();
    }
}
