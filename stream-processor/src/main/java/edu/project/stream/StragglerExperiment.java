package edu.project.stream;

import java.io.*;
import java.net.*;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/**
 * Stage 6: Distributed temperature sensor processing
 * under different straggler conditions.
 */
public class StragglerExperiment {

    static final int EVENTS = 40;
    static final int CHECKPOINT_EVERY = 10;
    static final int SOURCE_INTERVAL_MS = 8;

    static final int FIRST_SLOW_EVENT = 11;
    static final int LAST_SLOW_EVENT = 25;

    static final int BASE_PORT = 19100;

    // ==========================================
    // EXPERIMENT SCENARIOS
    // ==========================================

    enum Scenario {

        BASELINE(0, 0),
        MODERATE(25, 0),
        SEVERE(70, 0),
        STALL(0, 400);

        final int delayMs;
        final int stallMs;

        Scenario(int delayMs, int stallMs) {

            this.delayMs = delayMs;
            this.stallMs = stallMs;
        }
    }

    // ==========================================
    // ACK VALIDATION
    // ==========================================

    static void require(
            String actual,
            String expected) throws IOException {

        if (!expected.equals(actual)) {

            throw new IOException(
                    "Expected '" + expected
                            + "' but received '" + actual + "'");
        }
    }

    // ==========================================
    // TCP CONNECTION
    // ==========================================

    static Socket connect(int port) throws Exception {

        IOException last = null;

        for (int i = 0; i < 120; i++) {

            Socket socket = new Socket();

            try {

                socket.connect(
                        new InetSocketAddress(
                                "127.0.0.1", port),
                        300);

                socket.setSoTimeout(20000);

                return socket;

            } catch (IOException e) {

                last = e;

                socket.close();

                Thread.sleep(40);
            }
        }

        throw new IOException(
                "Could not connect to port " + port,
                last);
    }

    // ==========================================
    // EXPECTED TEMPERATURE STATE
    // ==========================================

    static TemperatureState expectedState(int events) {

        TemperatureState expected =
                new TemperatureState();

        for (int id = 1; id <= events; id++) {

            expected.process(
                    SensorDataGenerator.generate(id));
        }

        return expected;
    }

    // ==========================================
    // WORKER PROCESS
    // ==========================================

    static void worker(
            int index,
            int portBase,
            Scenario scenario) throws Exception {

        try (ServerSocket server = new ServerSocket()) {

            server.setReuseAddress(true);

            server.bind(
                    new InetSocketAddress(portBase + index));

            try (
                    Socket upstream = server.accept();

                    BufferedReader in = new BufferedReader(
                            new InputStreamReader(
                                    upstream.getInputStream()));

                    PrintWriter upstreamAck = new PrintWriter(
                            upstream.getOutputStream(),
                            true)) {

                Socket downstream = null;

                try {

                    if (index < 3) {

                        downstream =
                                connect(portBase + index + 1);
                    }

                    PrintWriter forward =
                            downstream == null
                                    ? null
                                    : new PrintWriter(
                                            downstream.getOutputStream(),
                                            true);

                    BufferedReader downstreamAck =
                            downstream == null
                                    ? null
                                    : new BufferedReader(
                                            new InputStreamReader(
                                                    downstream.getInputStream()));

                    int lastEvent = 0;

                    TemperatureState temperatureState =
                            new TemperatureState();

                    Map<Integer, String> snapshots =
                            new HashMap<>();

                    String line;

                    while ((line = in.readLine()) != null) {

                        // --------------------------
                        // PROCESS SENSOR READING
                        // --------------------------

                        if (line.startsWith("EVENT ")) {

                            String[] parts =
                                    line.split(" ", 3);

                            int id =
                                    Integer.parseInt(parts[1]);

                            SensorReading reading =
                                    SensorReading.deserialize(
                                            parts[2]);

                            if (reading.eventId() != id) {

                                throw new IOException(
                                        "Event ID mismatch");
                            }

                            if (id != lastEvent + 1) {

                                throw new IOException(
                                        "Worker-" + index
                                                + " unexpected event "
                                                + id);
                            }

                            // ----------------------
                            // INJECT STRAGGLER
                            // ----------------------

                            if (index == 2) {

                                if (scenario == Scenario.STALL
                                        && id == 18) {

                                    Thread.sleep(
                                            scenario.stallMs);

                                } else if (
                                        id >= FIRST_SLOW_EVENT
                                        && id <= LAST_SLOW_EVENT) {

                                    Thread.sleep(
                                            scenario.delayMs);
                                }
                            }

                            temperatureState.process(reading);

                            lastEvent = id;

                            // Forward to next worker.

                            if (forward != null) {

                                forward.println(line);

                                if (forward.checkError()) {

                                    throw new IOException(
                                            "Downstream send failed");
                                }

                                require(
                                        downstreamAck.readLine(),
                                        "EVENT_OK " + id);
                            }

                            upstreamAck.println(
                                    "EVENT_OK " + id);
                        }

                        // --------------------------
                        // CHECKPOINT BARRIER
                        // --------------------------

                        else if (line.startsWith(
                                "CHECKPOINT ")) {

                            int checkpointId =
                                    Integer.parseInt(
                                            line.substring(11));

                            int expectedEvent =
                                    checkpointId * CHECKPOINT_EVERY;

                            if (lastEvent != expectedEvent) {

                                throw new IllegalStateException(
                                        "Worker-" + index
                                                + " inconsistent checkpoint");
                            }

                            // Capture independent in-memory state.

                            snapshots.put(
                                    checkpointId,
                                    temperatureState.serialize());

                            if (forward != null) {

                                forward.println(line);

                                if (forward.checkError()) {

                                    throw new IOException(
                                            "Downstream send failed");
                                }

                                require(
                                        downstreamAck.readLine(),
                                        "CHECKPOINT_OK "
                                                + checkpointId);
                            }

                            upstreamAck.println(
                                    "CHECKPOINT_OK "
                                            + checkpointId);
                        }

                        // --------------------------
                        // FINAL STATE VERIFICATION
                        // --------------------------

                        else if (line.equals("END")) {

                            TemperatureState expected =
                                    expectedState(EVENTS);

                            boolean correct =
                                    lastEvent == EVENTS
                                            && temperatureState.serialize()
                                            .equals(expected.serialize());

                            // Verify all captured snapshots.

                            correct &= snapshots.size()
                                    == EVENTS / CHECKPOINT_EVERY;

                            for (int cp = 1;
                                 cp <= EVENTS / CHECKPOINT_EVERY;
                                 cp++) {

                                TemperatureState expectedSnapshot =
                                        expectedState(
                                                cp * CHECKPOINT_EVERY);

                                correct &= expectedSnapshot.serialize()
                                        .equals(snapshots.get(cp));
                            }

                            System.out.println(
                                    "Worker-" + index
                                            + " | "
                                            + temperatureState
                                            + " | Checkpoints: "
                                            + snapshots.size()
                                            + " | Correctness: "
                                            + (correct ? "PASS" : "FAIL"));

                            if (!correct) {

                                throw new IllegalStateException(
                                        "Worker-" + index
                                                + " correctness failed");
                            }

                            if (forward != null) {

                                forward.println("END");

                                require(
                                        downstreamAck.readLine(),
                                        "END_OK");
                            }

                            upstreamAck.println("END_OK");

                            break;
                        }

                        else {

                            throw new IOException(
                                    "Unknown message: " + line);
                        }
                    }

                } finally {

                    if (downstream != null) {

                        downstream.close();
                    }
                }
            }
        }
    }

    // ==========================================
    // EXPERIMENT RESULT
    // ==========================================

    static class Result {

        Scenario scenario;

        double elapsedMs;
        double throughput;

        double averageCheckpointMs;
        double maxCheckpointMs;

        double checkpoint20Ms;
        double checkpoint30Ms;

        double averageEventLatencyMs;
        double p50LatencyMs;
        double p95LatencyMs;
        double p99LatencyMs;
        double maxEventLatencyMs;

        int peakOutstanding;

        boolean pass;
    }

    // ==========================================
    // PERCENTILE CALCULATION
    // ==========================================

    static double percentile(
            List<Double> values,
            double percentile) {

        if (values.isEmpty()) {

            return 0.0;
        }

        List<Double> sorted =
                new ArrayList<>(values);

        Collections.sort(sorted);

        int index = (int) Math.ceil(
                percentile / 100.0 * sorted.size()) - 1;

        index = Math.max(
                0,
                Math.min(index, sorted.size() - 1));

        return sorted.get(index);
    }

    // ==========================================
    // RUN INDIVIDUAL SCENARIO
    // ==========================================

    static Result runScenario(
            Scenario scenario,
            int number) throws Exception {

        int portBase =
                BASE_PORT + number * 10;

        String java = Paths.get(
                System.getProperty("java.home"),
                "bin",
                "java").toString();

        String cp =
                System.getProperty("java.class.path");

        List<Process> processes =
                new ArrayList<>();

        ExecutorService writerPool =
                Executors.newSingleThreadExecutor();

        System.out.println(
                "\n===== " + scenario + " =====");

        try {

            // Start downstream workers first.

            for (int i = 3; i >= 1; i--) {

                Process p = new ProcessBuilder(
                        java,
                        "-cp",
                        cp,
                        StragglerExperiment.class.getName(),
                        "worker",
                        String.valueOf(i),
                        String.valueOf(portBase),
                        scenario.name())
                        .inheritIO()
                        .start();

                processes.add(p);
            }

            try (
                    Socket source = connect(portBase + 1);

                    BufferedReader ack = new BufferedReader(
                            new InputStreamReader(
                                    source.getInputStream()));

                    PrintWriter send = new PrintWriter(
                            source.getOutputStream(),
                            true)) {

                ConcurrentMap<Integer, Long> checkpointSent =
                        new ConcurrentHashMap<>();

                ConcurrentMap<Integer, Double> checkpointLatencies =
                        new ConcurrentHashMap<>();

                ConcurrentMap<Integer, Long> eventSent =
                        new ConcurrentHashMap<>();

                List<Double> eventLatencies =
                        new ArrayList<>();

                AtomicInteger outstanding =
                        new AtomicInteger();

                AtomicInteger peakOutstanding =
                        new AtomicInteger();

                long start =
                        System.nanoTime();

                // ==============================
                // SOURCE THREAD
                // ==============================

                Future<?> sending =
                        writerPool.submit(() -> {

                    try {

                        for (int id = 1;
                             id <= EVENTS;
                             id++) {

                            SensorReading reading =
                                    SensorDataGenerator.generate(id);

                            String message =
                                    "EVENT " + id + " "
                                            + reading.serialize();

                            eventSent.put(
                                    id,
                                    System.nanoTime());

                            int inFlight =
                                    outstanding.incrementAndGet();

                            peakOutstanding.accumulateAndGet(
                                    inFlight,
                                    Math::max);

                            send.println(message);

                            if (send.checkError()) {

                                throw new IOException(
                                        "Source send failed");
                            }

                            // Inject ordered checkpoint barrier.

                            if (id % CHECKPOINT_EVERY == 0) {

                                int checkpoint =
                                        id / CHECKPOINT_EVERY;

                                checkpointSent.put(
                                        checkpoint,
                                        System.nanoTime());

                                send.println(
                                        "CHECKPOINT " + checkpoint);

                                if (send.checkError()) {

                                    throw new IOException(
                                            "Barrier send failed");
                                }
                            }

                            Thread.sleep(SOURCE_INTERVAL_MS);
                        }

                        send.println("END");

                        if (send.checkError()) {

                            throw new IOException(
                                    "END send failed");
                        }

                    } catch (Exception e) {

                        throw new CompletionException(e);
                    }
                });

                // ==============================
                // RECEIVE PIPELINE ACKS
                // ==============================

                int eventAcks = 0;
                int checkpointAcks = 0;

                while (true) {

                    String line =
                            ack.readLine();

                    if (line == null) {

                        throw new IOException(
                                "Worker pipeline closed unexpectedly");
                    }

                    // --------------------------
                    // EVENT ACKNOWLEDGMENT
                    // --------------------------

                    if (line.startsWith("EVENT_OK ")) {

                        int id = Integer.parseInt(
                                line.substring(9));

                        if (id != eventAcks + 1) {

                            throw new IOException(
                                    "Out-of-order ACK: " + line);
                        }

                        Long sentAt =
                                eventSent.remove(id);

                        if (sentAt == null) {

                            throw new IOException(
                                    "Missing event timestamp " + id);
                        }

                        double latency =
                                (System.nanoTime() - sentAt)
                                        / 1_000_000.0;

                        eventLatencies.add(latency);

                        eventAcks++;

                        outstanding.decrementAndGet();
                    }

                    // --------------------------
                    // CHECKPOINT ACKNOWLEDGMENT
                    // --------------------------

                    else if (line.startsWith(
                            "CHECKPOINT_OK ")) {

                        int id = Integer.parseInt(
                                line.substring(14));

                        if (id != checkpointAcks + 1) {

                            throw new IOException(
                                    "Out-of-order checkpoint: "
                                            + line);
                        }

                        checkpointAcks++;

                        Long started =
                                checkpointSent.get(id);

                        if (started == null) {

                            throw new IOException(
                                    "Missing checkpoint start "
                                            + id);
                        }

                        double ms =
                                (System.nanoTime() - started)
                                        / 1_000_000.0;

                        checkpointLatencies.put(id, ms);

                        System.out.printf(
                                Locale.US,
                                "Checkpoint %d after event %d"
                                        + " | Latency: %.2f ms%n",
                                id,
                                id * CHECKPOINT_EVERY,
                                ms);
                    }

                    else if (line.equals("END_OK")) {

                        break;
                    }

                    else {

                        throw new IOException(
                                "Unexpected ACK: " + line);
                    }
                }

                sending.get(
                        25,
                        TimeUnit.SECONDS);

                long finish =
                        System.nanoTime();

                // ==============================
                // CALCULATE PERFORMANCE METRICS
                // ==============================

                Result r = new Result();

                r.scenario = scenario;

                r.elapsedMs =
                        (finish - start) / 1_000_000.0;

                r.throughput =
                        EVENTS * 1000.0 / r.elapsedMs;

                r.averageCheckpointMs =
                        checkpointLatencies.values()
                                .stream()
                                .mapToDouble(Double::doubleValue)
                                .average()
                                .orElse(0);

                r.maxCheckpointMs =
                        checkpointLatencies.values()
                                .stream()
                                .mapToDouble(Double::doubleValue)
                                .max()
                                .orElse(0);

                r.checkpoint20Ms =
                        checkpointLatencies.getOrDefault(
                                2, 0.0);

                r.checkpoint30Ms =
                        checkpointLatencies.getOrDefault(
                                3, 0.0);

                r.averageEventLatencyMs =
                        eventLatencies.stream()
                                .mapToDouble(Double::doubleValue)
                                .average()
                                .orElse(0);

                r.maxEventLatencyMs =
                        eventLatencies.stream()
                                .mapToDouble(Double::doubleValue)
                                .max()
                                .orElse(0);

                r.p50LatencyMs =
                        percentile(eventLatencies, 50);

                r.p95LatencyMs =
                        percentile(eventLatencies, 95);

                r.p99LatencyMs =
                        percentile(eventLatencies, 99);

                r.peakOutstanding =
                        peakOutstanding.get();

                r.pass =
                        eventAcks == EVENTS
                                && checkpointAcks
                                == EVENTS / CHECKPOINT_EVERY
                                && outstanding.get() == 0
                                && eventLatencies.size() == EVENTS;

                if (!r.pass) {

                    throw new IllegalStateException(
                            "Incorrect ACK counts");
                }

                System.out.printf(
                        Locale.US,
                        "Scenario completed in %.2f ms%n",
                        r.elapsedMs);

                System.out.printf(
                        Locale.US,
                        "Throughput: %.2f events/sec%n",
                        r.throughput);

                System.out.printf(
                        Locale.US,
                        "Average event latency: %.2f ms%n",
                        r.averageEventLatencyMs);

                System.out.println(
                        "Peak outstanding events: "
                                + r.peakOutstanding);

                System.out.println(
                        "Correctness: PASS");

                return r;
            }

        } finally {

            writerPool.shutdownNow();

            for (Process p : processes) {

                if (p.isAlive()) {

                    p.destroy();
                }
            }

            for (Process p : processes) {

                if (!p.waitFor(
                        2,
                        TimeUnit.SECONDS)) {

                    p.destroyForcibly();

                    p.waitFor(
                            2,
                            TimeUnit.SECONDS);
                }
            }
        }
    }

    // ==========================================
    // COORDINATOR
    // ==========================================

    static void coordinator() throws Exception {

        System.out.println(
                "STAGE 6: SENSOR STRAGGLER EXPERIMENT");

        System.out.println(
                "Temperature readings: " + EVENTS);

        System.out.println("Sensors: 3");

        System.out.println("Workers: 3");

        System.out.println(
                "Source interval: "
                        + SOURCE_INTERVAL_MS + " ms");

        System.out.println(
                "Checkpoint interval: "
                        + CHECKPOINT_EVERY + " events");

        System.out.println(
                "Worker-2 slowdown: events 11-25");

        System.out.println(
                "Worker-2 stall: event 18");

        System.out.println();

        System.out.println(
                "Expected final temperature state:");

        System.out.println(
                expectedState(EVENTS));

        List<Result> results =
                new ArrayList<>();

        int i = 0;

        for (Scenario scenario : Scenario.values()) {

            results.add(
                    runScenario(scenario, i++));
        }

        // ======================================
        // THROUGHPUT AND CHECKPOINT COMPARISON
        // ======================================

        System.out.println();

        System.out.println(
                "================ CHECKPOINT COMPARISON ================");

        System.out.printf(
                "%-12s %12s %12s %12s %12s %12s %12s%n",
                "Scenario",
                "Elapsed ms",
                "Events/sec",
                "Avg CP ms",
                "Max CP ms",
                "CP20 ms",
                "CP30 ms");

        for (Result r : results) {

            System.out.printf(
                    Locale.US,
                    "%-12s %12.2f %12.2f %12.2f "
                            + "%12.2f %12.2f %12.2f%n",
                    r.scenario,
                    r.elapsedMs,
                    r.throughput,
                    r.averageCheckpointMs,
                    r.maxCheckpointMs,
                    r.checkpoint20Ms,
                    r.checkpoint30Ms);
        }

        // ======================================
        // EVENT LATENCY COMPARISON
        // ======================================

        System.out.println();

        System.out.println(
                "================ EVENT LATENCY COMPARISON ================");

        System.out.printf(
                "%-12s %12s %12s %12s %12s %12s%n",
                "Scenario",
                "Avg ms",
                "P50 ms",
                "P95 ms",
                "P99 ms",
                "Max ms");

        for (Result r : results) {

            System.out.printf(
                    Locale.US,
                    "%-12s %12.2f %12.2f %12.2f "
                            + "%12.2f %12.2f%n",
                    r.scenario,
                    r.averageEventLatencyMs,
                    r.p50LatencyMs,
                    r.p95LatencyMs,
                    r.p99LatencyMs,
                    r.maxEventLatencyMs);
        }

        // ======================================
        // STRAGGLER IMPACT
        // ======================================

        Result baseline = results.get(0);

        System.out.println();

        System.out.println(
                "================ STRAGGLER IMPACT ================");

        System.out.printf(
                "%-12s %18s %18s %14s %10s%n",
                "Scenario",
                "Throughput loss %",
                "CP latency factor",
                "Peak pending",
                "Correctness");

        for (Result r : results) {

            double throughputLoss =
                    (baseline.throughput - r.throughput)
                            / baseline.throughput * 100.0;

            double checkpointFactor =
                    r.averageCheckpointMs
                            / baseline.averageCheckpointMs;

            System.out.printf(
                    Locale.US,
                    "%-12s %18.2f %18.2f %14d %10s%n",
                    r.scenario,
                    throughputLoss,
                    checkpointFactor,
                    r.peakOutstanding,
                    r.pass ? "PASS" : "FAIL");
        }

        System.out.println();

        System.out.println(
                "All times are real elapsed wall-clock measurements.");

        System.out.println(
                "Event latency is measured from source send "
                        + "to pipeline ACK.");

        System.out.println(
                "Checkpoint latency is measured from barrier send "
                        + "to pipeline ACK.");

        System.out.println(
                "Checkpoint snapshots are maintained in memory.");

        System.out.println(
                "CP20 and CP30 correspond to barriers "
                        + "after events 20 and 30.");

        System.out.println(
                "Outstanding events are an application-level "
                        + "proxy, not TCP buffer occupancy.");

        System.out.println(
                "Percentiles use the nearest-rank method.");
    }

    // ==========================================
    // MAIN
    // ==========================================

    public static void main(String[] args)
            throws Exception {

        if (args.length > 0
                && args[0].equals("worker")) {

            worker(
                    Integer.parseInt(args[1]),
                    Integer.parseInt(args[2]),
                    Scenario.valueOf(args[3]));

        } else {

            coordinator();
        }
    }
}