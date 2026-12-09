package edu.project.stream;

import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

/**
 * Stage 7: Temperature sensor processing with
 * straggler detection and adaptive flow control.
 */
public class StragglerDetectionExperiment {

    static final int N = 60;
    static final int PORT = 19610;
    static final int BASE_DELAY_MS = 8;

    static final int SLOW_FROM = 11;
    static final int SLOW_TO = 35;
    static final int SLOW_MS = 45;

    static final int NORMAL_WINDOW = 32;
    static final int RESTRICTED_WINDOW = 3;

    static final long DETECT_NS =
            TimeUnit.MILLISECONDS.toNanos(90);

    static final long NORMAL_LATENCY_NS =
            TimeUnit.MILLISECONDS.toNanos(35);

    static final int HEALTHY_ACKS_REQUIRED = 3;

    // ==========================================
    // EXPECTED TEMPERATURE STATE
    // ==========================================

    static TemperatureState expectedState() {

        TemperatureState expected =
                new TemperatureState();

        for (int id = 1; id <= N; id++) {

            expected.process(
                    SensorDataGenerator.generate(id));
        }

        return expected;
    }

    // ==========================================
    // WORKER PROCESS
    // ==========================================

    static void worker(int index) throws Exception {

        try (ServerSocket server = new ServerSocket()) {

            server.setReuseAddress(true);

            server.bind(
                    new InetSocketAddress(PORT + index));

            try (Socket upstream = server.accept()) {

                upstream.setTcpNoDelay(true);
                upstream.setSoTimeout(20000);

                BufferedReader input =
                        new BufferedReader(
                                new InputStreamReader(
                                        upstream.getInputStream()));

                PrintWriter output =
                        new PrintWriter(
                                upstream.getOutputStream(),
                                true);

                Socket downstream = null;

                try {

                    if (index < 3) {

                        downstream =
                                connect(PORT + index + 1);
                    }

                    PrintWriter nextOut =
                            downstream == null
                                    ? null
                                    : new PrintWriter(
                                            downstream.getOutputStream(),
                                            true);

                    BufferedReader nextIn =
                            downstream == null
                                    ? null
                                    : new BufferedReader(
                                            new InputStreamReader(
                                                    downstream.getInputStream()));

                    int last = 0;

                    TemperatureState temperatureState =
                            new TemperatureState();

                    String line;

                    while ((line = input.readLine()) != null) {

                        // --------------------------
                        // FINAL STATE VERIFICATION
                        // --------------------------

                        if (line.equals("END")) {

                            boolean correct =
                                    last == N
                                            && temperatureState.serialize()
                                            .equals(
                                                    expectedState()
                                                            .serialize());

                            System.out.println(
                                    "Worker-" + index
                                            + " | "
                                            + temperatureState
                                            + " | Correctness: "
                                            + (correct ? "PASS" : "FAIL"));

                            if (!correct) {

                                throw new IOException(
                                        "Worker-" + index
                                                + " incorrect state");
                            }

                            if (nextOut != null) {

                                nextOut.println("END");

                                expect(nextIn, "END_OK");
                            }

                            output.println("END_OK");

                            break;
                        }

                        // --------------------------
                        // PROCESS SENSOR READING
                        // --------------------------

                        String[] parts =
                                line.split(" ", 3);

                        if (parts.length != 3
                                || !parts[0].equals("EVENT")) {

                            throw new IOException(
                                    "Bad event: " + line);
                        }

                        int id =
                                Integer.parseInt(parts[1]);

                        SensorReading reading =
                                SensorReading.deserialize(
                                        parts[2]);

                        if (reading.eventId() != id) {

                            throw new IOException(
                                    "Event ID mismatch");
                        }

                        if (id != last + 1) {

                            throw new IOException(
                                    "Worker-" + index
                                            + " expected "
                                            + (last + 1)
                                            + " got " + id);
                        }

                        // Inject artificial slowdown.

                        if (index == 2
                                && id >= SLOW_FROM
                                && id <= SLOW_TO) {

                            Thread.sleep(SLOW_MS);
                        }

                        temperatureState.process(reading);

                        last = id;

                        if (nextOut != null) {

                            nextOut.println(line);

                            if (nextOut.checkError()) {

                                throw new IOException(
                                        "Downstream send failed");
                            }

                            expect(nextIn, "OK " + id);
                        }

                        output.println("OK " + id);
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
    // ACK VALIDATION
    // ==========================================

    static void expect(
            BufferedReader reader,
            String expected) throws IOException {

        String actual =
                reader.readLine();

        if (!expected.equals(actual)) {

            throw new IOException(
                    "Expected " + expected
                            + " got " + actual);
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

                socket.setTcpNoDelay(true);
                socket.setSoTimeout(20000);

                return socket;

            } catch (IOException ex) {

                last = ex;

                socket.close();

                Thread.sleep(25);
            }
        }

        throw new IOException(
                "Cannot connect to " + port,
                last);
    }

    // ==========================================
    // MONITORING STATE
    // ==========================================

    static class Monitor {

        final long[] sentAt =
                new long[N + 1];

        final long[] latency =
                new long[N + 1];

        final boolean[] warned =
                new boolean[N + 1];

        int sent = 0;
        int acked = 0;

        int detections = 0;
        int peakOutstanding = 0;

        int activations = 0;
        int deactivations = 0;

        int healthyAcks = 0;

        boolean throttled = false;

        long throttleStarted = 0;
        long totalThrottleNs = 0;

        Throwable error = null;

        int outstanding() {

            return sent - acked;
        }

        int window(boolean adaptive) {

            return adaptive && throttled
                    ? RESTRICTED_WINDOW
                    : NORMAL_WINDOW;
        }
    }

    // ==========================================
    // STRAGGLER DETECTION
    // ==========================================

    static void inspectOldest(
            Monitor monitor,
            boolean adaptive) {

        int oldest =
                monitor.acked + 1;

        if (oldest > monitor.sent
                || monitor.sentAt[oldest] == 0) {

            return;
        }

        long age =
                System.nanoTime()
                        - monitor.sentAt[oldest];

        if (!monitor.warned[oldest]
                && age >= DETECT_NS) {

            monitor.warned[oldest] = true;

            monitor.detections++;

            System.out.printf(
                    Locale.US,
                    "STRAGGLER SUSPECTED: event %d"
                            + " pending for %.2f ms%n",
                    oldest,
                    age / 1_000_000.0);

            if (adaptive && !monitor.throttled) {

                monitor.throttled = true;

                monitor.activations++;

                monitor.healthyAcks = 0;

                monitor.throttleStarted =
                        System.nanoTime();

                System.out.println(
                        "MITIGATION: source window "
                                + NORMAL_WINDOW
                                + " -> "
                                + RESTRICTED_WINDOW);
            }
        }
    }

    // ==========================================
    // ADAPTIVE WINDOW RESTORATION
    // ==========================================

    static void inspectRecovery(
            Monitor monitor,
            boolean adaptive,
            long eventLatency) {

        if (!adaptive || !monitor.throttled) {

            return;
        }

        // Use observed latency, not the known
        // end of the injected slowdown.

        if (eventLatency < NORMAL_LATENCY_NS
                && monitor.outstanding() <= 2) {

            monitor.healthyAcks++;

        } else {

            monitor.healthyAcks = 0;
        }

        if (monitor.healthyAcks
                >= HEALTHY_ACKS_REQUIRED) {

            monitor.throttled = false;

            monitor.deactivations++;

            monitor.totalThrottleNs +=
                    System.nanoTime()
                            - monitor.throttleStarted;

            monitor.healthyAcks = 0;

            System.out.println(
                    "RECOVERY DETECTED: source window "
                            + RESTRICTED_WINDOW
                            + " -> "
                            + NORMAL_WINDOW);
        }
    }

    // ==========================================
    // EXPERIMENT RESULT
    // ==========================================

    static class Result {

        String mode;

        double elapsedMs;
        double throughput;

        double avgLatencyMs;
        double p50LatencyMs;
        double p95LatencyMs;
        double p99LatencyMs;
        double maxLatencyMs;

        double throttleDurationMs;
        double sourceWaitMs;

        int detections;
        int peakOutstanding;

        int flowControlActivations;
        int flowControlDeactivations;

        boolean correct;
    }

    // ==========================================
    // PERCENTILE CALCULATION
    // ==========================================

    static double percentile(
            double[] values,
            double percentile) {

        double[] sorted =
                values.clone();

        Arrays.sort(sorted);

        int index =
                (int) Math.ceil(
                        percentile / 100.0
                                * sorted.length) - 1;

        index = Math.max(
                0,
                Math.min(index, sorted.length - 1));

        return sorted[index];
    }

    // ==========================================
    // RUN EXPERIMENT
    // ==========================================

    static Result run(
            String mode,
            boolean adaptive) throws Exception {

        System.out.println(
                "\n========== " + mode + " ==========");

        List<Process> children =
                new ArrayList<>();

        String java = Paths.get(
                System.getProperty("java.home"),
                "bin",
                "java").toString();

        String cp =
                System.getProperty("java.class.path");

        Socket source = null;

        ExecutorService readerThread =
                Executors.newSingleThreadExecutor();

        try {

            // Start separate worker JVMs.

            for (int index = 3;
                 index >= 1;
                 index--) {

                children.add(
                        new ProcessBuilder(
                                java,
                                "-cp",
                                cp,
                                StragglerDetectionExperiment
                                        .class.getName(),
                                "worker",
                                String.valueOf(index))
                                .inheritIO()
                                .start());
            }

            source =
                    connect(PORT + 1);

            PrintWriter send =
                    new PrintWriter(
                            source.getOutputStream(),
                            true);

            BufferedReader receive =
                    new BufferedReader(
                            new InputStreamReader(
                                    source.getInputStream()));

            final Monitor monitor =
                    new Monitor();

            long started =
                    System.nanoTime();

            long sourceWaitNs = 0;

            // ==================================
            // ACK RECEIVER THREAD
            // ==================================

            Future<?> reader =
                    readerThread.submit(() -> {

                try {

                    for (int id = 1;
                         id <= N;
                         id++) {

                        expect(
                                receive,
                                "OK " + id);

                        synchronized (monitor) {

                            long latency =
                                    System.nanoTime()
                                            - monitor.sentAt[id];

                            monitor.latency[id] =
                                    latency;

                            monitor.acked = id;

                            inspectRecovery(
                                    monitor,
                                    adaptive,
                                    latency);

                            monitor.notifyAll();
                        }
                    }

                } catch (Throwable ex) {

                    synchronized (monitor) {

                        monitor.error = ex;

                        monitor.notifyAll();
                    }
                }
            });

            // ==================================
            // SOURCE SEND LOOP
            // ==================================

            for (int id = 1;
                 id <= N;
                 id++) {

                SensorReading reading =
                        SensorDataGenerator.generate(id);

                String message =
                        "EVENT " + id + " "
                                + reading.serialize();

                synchronized (monitor) {

                    while (true) {

                        if (monitor.error != null) {

                            throw new IOException(
                                    "ACK reader failed",
                                    monitor.error);
                        }

                        // Detect first, then enforce the
                        // current sending window.

                        inspectOldest(
                                monitor,
                                adaptive);

                        if (monitor.outstanding()
                                < monitor.window(adaptive)) {

                            break;
                        }

                        long waitStarted =
                                System.nanoTime();

                        monitor.wait(5);

                        sourceWaitNs +=
                                System.nanoTime()
                                        - waitStarted;
                    }

                    monitor.sentAt[id] =
                            System.nanoTime();

                    monitor.sent = id;

                    monitor.peakOutstanding =
                            Math.max(
                                    monitor.peakOutstanding,
                                    monitor.outstanding());

                    send.println(message);

                    if (send.checkError()) {

                        throw new IOException(
                                "Source send failed");
                    }
                }

                Thread.sleep(BASE_DELAY_MS);
            }

            // ==================================
            // WAIT FOR REMAINING ACKS
            // ==================================

            synchronized (monitor) {

                while (monitor.acked < N) {

                    if (monitor.error != null) {

                        throw new IOException(
                                "ACK reader failed",
                                monitor.error);
                    }

                    inspectOldest(
                            monitor,
                            adaptive);

                    monitor.wait(5);
                }

                if (monitor.throttled) {

                    monitor.totalThrottleNs +=
                            System.nanoTime()
                                    - monitor.throttleStarted;
                }
            }

            reader.get(
                    3,
                    TimeUnit.SECONDS);

            send.println("END");

            if (send.checkError()) {

                throw new IOException(
                        "END send failed");
            }

            expect(receive, "END_OK");

            // ==================================
            // VERIFY WORKER COMPLETION
            // ==================================

            boolean correct =
                    monitor.acked == N
                            && monitor.outstanding() == 0;

            for (Process p : children) {

                if (!p.waitFor(
                        4,
                        TimeUnit.SECONDS)
                        || p.exitValue() != 0) {

                    correct = false;
                }
            }

            long elapsed =
                    System.nanoTime() - started;

            double[] latencies =
                    new double[N];

            for (int id = 1;
                 id <= N;
                 id++) {

                latencies[id - 1] =
                        monitor.latency[id]
                                / 1_000_000.0;
            }

            // ==================================
            // COLLECT PERFORMANCE METRICS
            // ==================================

            Result r = new Result();

            r.mode = mode;

            r.elapsedMs =
                    elapsed / 1_000_000.0;

            r.throughput =
                    N * 1_000_000_000.0 / elapsed;

            r.avgLatencyMs =
                    Arrays.stream(latencies)
                            .average()
                            .orElse(0);

            r.maxLatencyMs =
                    Arrays.stream(latencies)
                            .max()
                            .orElse(0);

            r.p50LatencyMs =
                    percentile(latencies, 50);

            r.p95LatencyMs =
                    percentile(latencies, 95);

            r.p99LatencyMs =
                    percentile(latencies, 99);

            r.detections =
                    monitor.detections;

            r.peakOutstanding =
                    monitor.peakOutstanding;

            r.flowControlActivations =
                    monitor.activations;

            r.flowControlDeactivations =
                    monitor.deactivations;

            r.throttleDurationMs =
                    monitor.totalThrottleNs
                            / 1_000_000.0;

            r.sourceWaitMs =
                    sourceWaitNs / 1_000_000.0;

            r.correct = correct;

            System.out.printf(
                    Locale.US,
                    "Elapsed: %.2f ms%n",
                    r.elapsedMs);

            System.out.printf(
                    Locale.US,
                    "Throughput: %.2f events/sec%n",
                    r.throughput);

            System.out.printf(
                    Locale.US,
                    "Average event latency: %.2f ms%n",
                    r.avgLatencyMs);

            System.out.println(
                    "Peak outstanding events: "
                            + r.peakOutstanding);

            System.out.println(
                    "Correctness: "
                            + (correct ? "PASS" : "FAIL"));

            if (!correct) {

                throw new IllegalStateException(
                        "Worker verification failed");
            }

            return r;

        } finally {

            if (source != null) {

                source.close();
            }

            readerThread.shutdownNow();

            for (Process p : children) {

                if (p.isAlive()) {

                    p.destroyForcibly();
                }
            }

            for (Process p : children) {

                p.waitFor(
                        2,
                        TimeUnit.SECONDS);
            }
        }
    }

    // ==========================================
    // TABLE HELPERS
    // ==========================================

    static void printDouble(
            String metric,
            double monitor,
            double adaptive) {

        System.out.printf(
                Locale.US,
                "%-34s %12.2f %12.2f%n",
                metric,
                monitor,
                adaptive);
    }

    static void printInt(
            String metric,
            int monitor,
            int adaptive) {

        System.out.printf(
                "%-34s %12d %12d%n",
                metric,
                monitor,
                adaptive);
    }

    // ==========================================
    // COMPARISON
    // ==========================================

    static void printComparison(
            Result a,
            Result b) {

        System.out.println();

        System.out.println(
                "================ SENSOR FLOW CONTROL COMPARISON ================");

        System.out.printf(
                "%-34s %12s %12s%n",
                "Metric",
                "Monitor",
                "Adaptive");

        printDouble(
                "Elapsed time (ms)",
                a.elapsedMs,
                b.elapsedMs);

        printDouble(
                "Throughput (events/sec)",
                a.throughput,
                b.throughput);

        printDouble(
                "Average event latency (ms)",
                a.avgLatencyMs,
                b.avgLatencyMs);

        printDouble(
                "P50 latency (ms)",
                a.p50LatencyMs,
                b.p50LatencyMs);

        printDouble(
                "P95 latency (ms)",
                a.p95LatencyMs,
                b.p95LatencyMs);

        printDouble(
                "P99 latency (ms)",
                a.p99LatencyMs,
                b.p99LatencyMs);

        printDouble(
                "Maximum event latency (ms)",
                a.maxLatencyMs,
                b.maxLatencyMs);

        printInt(
                "Peak outstanding events",
                a.peakOutstanding,
                b.peakOutstanding);

        printInt(
                "Straggler warnings",
                a.detections,
                b.detections);

        printInt(
                "Flow control activations",
                a.flowControlActivations,
                b.flowControlActivations);

        printInt(
                "Flow control deactivations",
                a.flowControlDeactivations,
                b.flowControlDeactivations);

        printDouble(
                "Throttled duration (ms)",
                a.throttleDurationMs,
                b.throttleDurationMs);

        printDouble(
                "Source window wait (ms)",
                a.sourceWaitMs,
                b.sourceWaitMs);

        System.out.printf(
                "%-34s %12s %12s%n",
                "Correctness",
                a.correct ? "PASS" : "FAIL",
                b.correct ? "PASS" : "FAIL");

        // ======================================
        // PERFORMANCE TRADE-OFF
        // ======================================

        double avgLatencyReduction =
                (a.avgLatencyMs - b.avgLatencyMs)
                        / a.avgLatencyMs * 100.0;

        double p95Reduction =
                (a.p95LatencyMs - b.p95LatencyMs)
                        / a.p95LatencyMs * 100.0;

        double backlogReduction =
                (a.peakOutstanding - b.peakOutstanding)
                        / (double) a.peakOutstanding
                        * 100.0;

        double throughputChange =
                (b.throughput - a.throughput)
                        / a.throughput * 100.0;

        System.out.println();

        System.out.println(
                "================ ADAPTIVE IMPACT ================");

        System.out.printf(
                Locale.US,
                "Average latency reduction: %.2f%%%n",
                avgLatencyReduction);

        System.out.printf(
                Locale.US,
                "P95 latency reduction: %.2f%%%n",
                p95Reduction);

        System.out.printf(
                Locale.US,
                "Peak outstanding reduction: %.2f%%%n",
                backlogReduction);

        System.out.printf(
                Locale.US,
                "Throughput change: %+.2f%%%n",
                throughputChange);

        System.out.println();

        System.out.println(
                "All durations are real elapsed measurements.");

        System.out.println(
                "Detection uses end-to-end ACK delay,"
                        + " not per-worker timing.");

        System.out.println(
                "Worker-2 is known from fault injection,"
                        + " not identified by the detector.");

        System.out.println(
                "Window restoration uses observed latency"
                        + " and outstanding events.");

        System.out.println(
                "Outstanding events are application-level counts,"
                        + " not TCP buffer occupancy.");

        System.out.println(
                "Event latency excludes time spent waiting"
                        + " before source submission.");

        System.out.println(
                "Source window wait measures time spent"
                        + " waiting for sending capacity.");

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
                    Integer.parseInt(args[1]));

            return;
        }

        System.out.println(
                "STAGE 7: SENSOR STRAGGLER DETECTION"
                        + " AND ADAPTIVE FLOW CONTROL");

        System.out.println(
                "Temperature readings: " + N);

        System.out.println("Sensors: 3");

        System.out.println("Workers: 3");

        System.out.println(
                "Worker-2 slowdown: "
                        + SLOW_MS
                        + " ms/event during events "
                        + SLOW_FROM
                        + "-"
                        + SLOW_TO);

        System.out.println(
                "Detection threshold: 90 ms");

        System.out.println(
                "Normal window: " + NORMAL_WINDOW);

        System.out.println(
                "Restricted window: "
                        + RESTRICTED_WINDOW);

        System.out.println(
                "Recovery condition: 3 consecutive ACKs"
                        + " below 35 ms with at most"
                        + " 2 outstanding events");

        System.out.println();

        System.out.println(
                "Expected final temperature state:");

        System.out.println(
                expectedState());

        Result monitor =
                run("MONITOR_ONLY", false);

        Result adaptive =
                run("ADAPTIVE_FLOW_CONTROL", true);

        printComparison(
                monitor,
                adaptive);
    }
}