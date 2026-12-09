package edu.project.stream;

import java.io.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.regex.*;

/**
 * Stage 13: Repeated sensor-processing benchmarks.
 *
 * Runs each experiment in a separate JVM and exports
 * measured results, descriptive statistics and SVG graphs.
 */
public final class Stage13Benchmark {

    static final Path OUT = Path.of(
        "sensor-benchmark-results",
        Instant.now().toString().replace(":", "-")
    );

    static final String[] EXPERIMENTS = {
        "RecoveryExperiment",
        "StragglerExperiment",
        "StragglerDetectionExperiment",
        "BarrierAlignmentExperiment",
        "DurableMultiInputRecoveryExperiment",
        "CheckpointFailureExperiment"
    };

    static final String NUMBER =
        "(-?\\d+(?:\\.\\d+)?(?:[eE][+-]?\\d+)?)";

    record Sample(
        String experiment,
        String scenario,
        String metric,
        double value,
        int trial
    ) {}

    record Key(
        String experiment,
        String scenario,
        String metric
    ) {}

    record Stats(
        int n,
        double mean,
        double sd,
        double min,
        double max
    ) {}

    static final List<Sample> samples = new ArrayList<>();
    static final List<String> runs = new ArrayList<>();

    // ==========================================
    // COMMON UTILITIES
    // ==========================================

    static String javaExe() {
        return Path.of(
            System.getProperty("java.home"),
            "bin", "java"
        ).toString();
    }

    static String csv(String s) {
        return "\"" + s.replace("\"", "\"\"") + "\"";
    }

    static String fmt(double value) {
        return String.format(Locale.US, "%.5f", value);
    }

    static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    static void add(
        String exp,
        String scenario,
        String metric,
        double value,
        int trial
    ) {
        require(
            Double.isFinite(value),
            "Invalid metric: " + metric
        );

        samples.add(
            new Sample(exp, scenario, metric, value, trial)
        );
    }

    static String section(String output, String heading) {

        int start = output.lastIndexOf(heading);

        require(
            start >= 0,
            "Missing section: " + heading
        );

        return output.substring(start);
    }

    static String between(
        String output,
        String first,
        String second
    ) {

        int start = output.indexOf(first);
        int end = output.indexOf(second);

        require(
            start >= 0 && end > start,
            "Missing table: " + first
        );

        return output.substring(start, end);
    }

    // ==========================================
    // METRIC PARSING
    // ==========================================

    static double[] values(
        String output,
        String label,
        int count
    ) {

        String regex =
            "(?m)^\\h*" + Pattern.quote(label);

        for (int i = 0; i < count; i++) {
            regex += "\\h+" + NUMBER;
        }

        regex += "\\h*$";

        Matcher matcher =
            Pattern.compile(regex).matcher(output);

        require(
            matcher.find(),
            "Missing metric row: " + label
        );

        double[] result = new double[count];

        for (int i = 0; i < count; i++) {
            result[i] =
                Double.parseDouble(matcher.group(i + 1));
        }

        return result;
    }

    static double scalar(String output, String label) {

        String regex =
            "(?m)^\\h*" + Pattern.quote(label)
            + "\\h*" + NUMBER
            + "(?:\\h+[^\\r\\n]*)?\\h*$";

        Matcher matcher =
            Pattern.compile(regex).matcher(output);

        require(
            matcher.find(),
            "Missing scalar metric: " + label
        );

        return Double.parseDouble(matcher.group(1));
    }

    static String normalize(String label) {

        return label.toLowerCase(Locale.ROOT)
            .replaceAll("[^a-z0-9]", "");
    }

    /**
     * Finds a numeric comparison row using explicit
     * alternative labels.
     */
    static double[] flexibleValues(
        String output,
        int count,
        String... labels
    ) {

        Set<String> accepted = new HashSet<>();

        for (String label : labels) {
            accepted.add(normalize(label));
        }

        String regex = "^(.+?)";

        for (int i = 0; i < count; i++) {
            regex += "\\h+" + NUMBER;
        }

        regex += "\\h*$";

        Pattern pattern = Pattern.compile(regex);

        for (String line : output.split("\\R")) {

            Matcher matcher =
                pattern.matcher(line.strip());

            if (!matcher.matches()) {
                continue;
            }

            if (!accepted.contains(
                    normalize(matcher.group(1)))) {
                continue;
            }

            double[] result = new double[count];

            for (int i = 0; i < count; i++) {

                result[i] = Double.parseDouble(
                    matcher.group(i + 2)
                );
            }

            return result;
        }

        throw new IllegalStateException(
            "Missing metric row; accepted labels: "
            + Arrays.toString(labels)
        );
    }

    static void row(
        String exp,
        String output,
        String metric,
        String[] scenarios,
        int trial,
        String... labels
    ) {

        double[] result = flexibleValues(
            output, scenarios.length, labels
        );

        for (int i = 0; i < scenarios.length; i++) {

            add(
                exp,
                scenarios[i],
                metric,
                result[i],
                trial
            );
        }
    }

    static void rows(
        String exp,
        String output,
        String[] scenarios,
        String[][] metrics,
        int trial
    ) {

        for (String[] metric : metrics) {

            String[] labels = Arrays.copyOfRange(
                metric, 1, metric.length
            );

            row(
                exp, output, metric[0],
                scenarios, trial, labels
            );
        }
    }

    static void scalarMetric(
        String exp,
        String scenario,
        String output,
        String label,
        String metric,
        int trial
    ) {

        add(
            exp,
            scenario,
            metric,
            scalar(output, label),
            trial
        );
    }

    static void correctness(
        String output,
        int scenarios
    ) {

        String regex =
            "(?m)^\\h*Correctness";

        for (int i = 0; i < scenarios; i++) {
            regex += "\\h+PASS";
        }

        regex += "\\h*$";

        require(
            Pattern.compile(regex).matcher(output).find(),
            "Correctness verification failed"
        );
    }

    // ==========================================
    // DISTRIBUTED SENSOR RECOVERY
    // ==========================================

    static void parseRecovery(
        String exp, String out, int trial
    ) {

        String result =
            section(out, "RECOVERY RESULTS");

        require(
            result.contains("Correctness: PASS"),
            "Sensor recovery failed"
        );

        String[][] metrics = {
            {"Total events:", "processed_events"},
            {"Completed checkpoints:", "checkpoints"},
            {"Worker crashes:", "worker_crashes"},
            {"Events replayed:", "replayed_events"},
            {"Average checkpoint duration:", "avg_checkpoint_ms"},
            {"Total checkpoint duration:", "total_checkpoint_ms"},
            {"Average global checkpoint size:", "avg_checkpoint_bytes"},
            {"Total checkpoint size:", "total_checkpoint_bytes"},
            {"Restart and source reconnect:", "restart_ms"},
            {"Replay duration:", "replay_ms"},
            {"Total recovery duration:", "recovery_ms"},
            {"Total elapsed time:", "elapsed_ms"},
            {"Effective throughput:", "throughput_events_sec"}
        };

        for (String[] metric : metrics) {

            scalarMetric(
                exp, "RECOVERY", result,
                metric[0], metric[1], trial
            );
        }
    }

    // ==========================================
    // STAGE 6: STRAGGLER PERFORMANCE
    // ==========================================

    static void parseStraggler(
        String exp, String out, int trial
    ) {

        String[] scenarios = {
            "BASELINE",
            "MODERATE",
            "SEVERE",
            "STALL"
        };

        String checkpointTable = between(
            out,
            "CHECKPOINT COMPARISON",
            "EVENT LATENCY COMPARISON"
        );

        String latencyTable = between(
            out,
            "EVENT LATENCY COMPARISON",
            "STRAGGLER IMPACT"
        );

        String impactTable =
            section(out, "STRAGGLER IMPACT");

        String[] checkpointMetrics = {
            "elapsed_ms",
            "throughput_events_sec",
            "avg_checkpoint_ms",
            "max_checkpoint_ms",
            "checkpoint20_ms",
            "checkpoint30_ms"
        };

        String[] latencyMetrics = {
            "avg_event_latency_ms",
            "p50_latency_ms",
            "p95_latency_ms",
            "p99_latency_ms",
            "max_event_latency_ms"
        };

        for (String scenario : scenarios) {

            double[] cp = values(
                checkpointTable, scenario, 6
            );

            for (int i = 0; i < cp.length; i++) {

                add(
                    exp, scenario,
                    checkpointMetrics[i],
                    cp[i], trial
                );
            }

            double[] latency = values(
                latencyTable, scenario, 5
            );

            for (int i = 0; i < latency.length; i++) {

                add(
                    exp, scenario,
                    latencyMetrics[i],
                    latency[i], trial
                );
            }

            String regex =
                "(?m)^\\h*" + Pattern.quote(scenario)
                + "\\h+" + NUMBER
                + "\\h+" + NUMBER
                + "\\h+" + NUMBER
                + "\\h+PASS\\h*$";

            Matcher matcher =
                Pattern.compile(regex).matcher(impactTable);

            require(
                matcher.find(),
                "Missing or failed straggler scenario: "
                + scenario
            );

            add(
                exp, scenario,
                "throughput_loss_pct",
                Double.parseDouble(matcher.group(1)),
                trial
            );

            add(
                exp, scenario,
                "checkpoint_latency_factor",
                Double.parseDouble(matcher.group(2)),
                trial
            );

            add(
                exp, scenario,
                "peak_outstanding",
                Double.parseDouble(matcher.group(3)),
                trial
            );
        }
    }

    // ==========================================
    // STAGE 7: ADAPTIVE FLOW CONTROL
    // ==========================================

    static void parseDetection(
        String exp, String out, int trial
    ) {

        String result = section(
            out, "SENSOR FLOW CONTROL COMPARISON"
        );

        String[] scenarios = {
            "MONITOR_ONLY",
            "ADAPTIVE_FLOW_CONTROL"
        };

        String[][] metrics = {
            {"elapsed_ms",
                "Elapsed time (ms)"},

            {"throughput_events_sec",
                "Throughput (events/sec)"},

            {"avg_event_latency_ms",
                "Average event latency (ms)"},

            {"p50_latency_ms",
                "P50 latency (ms)"},

            {"p95_latency_ms",
                "P95 latency (ms)"},

            {"p99_latency_ms",
                "P99 latency (ms)"},

            {"max_event_latency_ms",
                "Maximum event latency (ms)"},

            {"peak_outstanding",
                "Peak outstanding events"},

            {"straggler_warnings",
                "Straggler warnings"},

            {"flow_control_activations",
                "Flow control activations"},

            {"flow_control_deactivations",
                "Flow control deactivations"},

            {"throttled_duration_ms",
                "Throttled duration (ms)"},

            {"source_window_wait_ms",
                "Source window wait (ms)"}
        };

        rows(exp, result, scenarios, metrics, trial);

        correctness(result, 2);
    }

    // ==========================================
    // STAGE 8: BARRIER ALIGNMENT
    // ==========================================

    static void parseAlignment(
        String exp, String out, int trial
    ) {

        String[] scenarios = {
            "ALIGNED",
            "UNALIGNED"
        };

        String[][] metrics = {
            {"barrier_span_ms",
                "Barrier span (ms)",
                "Barrier arrival span (ms)",
                "Barrier alignment span (ms)"},

            {"snapshot_start_ms",
                "Snapshot start delay (ms)",
                "Snapshot initiation delay (ms)",
                "Snapshot start latency (ms)"},

            {"snapshot_capture_ms",
                "Snapshot capture time (ms)",
                "Snapshot capture duration (ms)",
                "Snapshot copy time (ms)"},

            {"elapsed_ms",
                "Execution time (ms)",
                "Total execution time (ms)",
                "Elapsed time (ms)",
                "Total elapsed time (ms)"},

            {"throughput_events_sec",
                "Throughput (events/sec)",
                "Throughput (events/s)",
                "Effective throughput (events/sec)"},

            {"max_buffered",
                "Max buffered readings",
                "Maximum buffered readings",
                "Max buffered events",
                "Max buffered records"},

            {"operator_records",
                "Operator snapshot records",
                "Operator state records",
                "Operator records",
                "Operator snapshot readings"},

            {"channel_records",
                "Channel-state records",
                "Channel state records",
                "In-flight records captured",
                "Channel records"},

            {"checkpoint_records",
                "Total checkpoint records",
                "Total checkpoint readings",
                "Total checkpointed records"},

            {"operator_bytes",
                "Operator payload bytes",
                "Operator state bytes",
                "Operator snapshot bytes"},

            {"channel_bytes",
                "Channel-state payload bytes",
                "Channel state payload bytes",
                "Channel payload bytes",
                "Channel-state bytes"},

            {"checkpoint_bytes",
                "Total checkpoint payload bytes",
                "Total payload bytes",
                "Total checkpoint bytes"},

            {"processed_events",
                "Readings processed",
                "Events processed",
                "Final readings processed",
                "Total readings processed"}
        };

        rows(exp, out, scenarios, metrics, trial);

        correctness(out, 2);
    }

    // ==========================================
    // STAGE 9: DURABLE MULTI-INPUT RECOVERY
    // ==========================================

    static void parseDurable(
        String exp, String out, int trial
    ) {

        String[] scenarios = {
            "ALIGNED",
            "UNALIGNED"
        };

        String[][] metrics = {
            {"operator_records",
                "Operator snapshot records",
                "Operator state records",
                "Operator records"},

            {"channel_records",
                "Channel-state records",
                "Channel state records",
                "Channel records",
                "In-flight records captured"},

            {"max_buffered",
                "Max buffered readings",
                "Maximum buffered readings",
                "Max buffered events",
                "Buffered events",
                "Buffered readings"},

            {"checkpoint_bytes",
                "Checkpoint file bytes",
                "Checkpoint file size (bytes)",
                "Durable checkpoint bytes",
                "Checkpoint bytes"},

            {"checkpoint_write_ms",
                "Checkpoint write time (ms)",
                "Checkpoint write duration (ms)",
                "Durable checkpoint write (ms)",
                "Durable write time (ms)"},

            {"termination_ms",
                "Worker termination (ms)",
                "Worker termination time (ms)",
                "Process termination (ms)",
                "Termination duration (ms)"},

            {"restore_ms",
                "State restoration (ms)",
                "State restoration time (ms)",
                "Restore duration (ms)",
                "Restore time (ms)"},

            {"restart_ms",
                "Restart to READY (ms)",
                "Restart duration (ms)",
                "Worker restart (ms)"},

            {"replay_ms",
                "Replay phase (ms)",
                "Replay phase duration (ms)",
                "Replay duration (ms)",
                "Replay time (ms)"},

            {"recovery_ms",
                "Total recovery duration (ms)",
                "Total recovery time (ms)",
                "Recovery duration (ms)"},

            {"resubmitted_events",
                "Post-checkpoint readings replayed",
                "Post-checkpoint readings submitted",
                "Post-checkpoint submissions",
                "Post-checkpoint readings",
                "Readings submitted after restart",
                "Readings replayed after restart"},

            {"replayed_events",
                "Previously processed readings replayed",
                "Redundant readings replayed",
                "Redundant replayed readings",
                "Redundant replay",
                "Redundant replayed events"},

            {"processed_events",
                "Final readings processed",
                "Final readings",
                "Readings processed",
                "Events processed"}
        };

        rows(exp, out, scenarios, metrics, trial);

        correctness(out, 2);

        require(
            out.contains(
                "STAGE 9 COMPLETE: ALIGNED PASS | UNALIGNED PASS"
            ),
            "Durable recovery completion marker missing"
        );
    }

    // ==========================================
    // STAGE 12: CHECKPOINT FAILURE
    // ==========================================

    static void parseFailure(
        String exp, String out, int trial
    ) {

        String result =
            section(out, "CHECKPOINT FAILURE COMPARISON");

        String[] scenarios = {
            "BASELINE",
            "CRASH_RECOVERY"
        };

        String[][] metrics = {
            {"processed_events",
                "Final readings"},

            {"checkpoints",
                "Completed checkpoints"},

            {"failed_checkpoints",
                "Failed checkpoints"},

            {"worker_crashes",
                "Worker crashes"},

            {"checkpoint_bytes",
                "Final checkpoint file bytes"},

            {"partial_bytes",
                "Partial checkpoint bytes"},

            {"restored_event",
                "Restored checkpoint event"},

            {"replayed_events",
                "Previously processed readings replayed"},

            {"new_readings",
                "New readings after recovery"},

            {"avg_checkpoint_ms",
                "Average successful checkpoint (ms)"},

            {"total_checkpoint_ms",
                "Total successful checkpoint time (ms)"},

            {"elapsed_ms",
                "Total elapsed time (ms)"},

            {"throughput_events_sec",
                "Effective throughput (events/sec)"}
        };

        rows(exp, result, scenarios, metrics, trial);

        correctness(result, 2);

        String[][] recoveryMetrics = {
            {"State restoration:", "restore_ms"},
            {"Restart to READY:", "restart_ms"},
            {"Replay duration:", "replay_ms"},
            {"Total recovery duration:", "recovery_ms"}
        };

        for (String[] metric : recoveryMetrics) {

            scalarMetric(
                exp,
                "CRASH_RECOVERY",
                result,
                metric[0],
                metric[1],
                trial
            );
        }

        require(
            out.contains(
                "COMMITTED_CHECKPOINT_INTACT event=10"
            ),
            "Committed checkpoint integrity failed"
        );

        require(
            out.contains("PARTIAL_CHECKPOINT_REJECTED"),
            "Partial checkpoint validation failed"
        );

        require(
            out.contains("CORRUPTED_CHECKPOINT_REJECTED"),
            "CRC32 verification failed"
        );

        require(
            out.contains(
                "STAGE 12 COMPLETE: BASELINE PASS"
                + " | MID-WRITE CRASH RECOVERY PASS"
            ),
            "Checkpoint failure experiment failed"
        );
    }

    // ==========================================
    // EXPERIMENT DISPATCH
    // ==========================================

    static void parse(
        String exp, String out, int trial
    ) {

        switch (exp) {

            case "RecoveryExperiment" ->
                parseRecovery(exp, out, trial);

            case "StragglerExperiment" ->
                parseStraggler(exp, out, trial);

            case "StragglerDetectionExperiment" ->
                parseDetection(exp, out, trial);

            case "BarrierAlignmentExperiment" ->
                parseAlignment(exp, out, trial);

            case "DurableMultiInputRecoveryExperiment" ->
                parseDurable(exp, out, trial);

            case "CheckpointFailureExperiment" ->
                parseFailure(exp, out, trial);

            default ->
                throw new IllegalArgumentException(exp);
        }
    }

    // ==========================================
    // INDEPENDENT JVM EXECUTION
    // ==========================================

    static void terminate(Process process) {

        process.descendants().forEach(
            ProcessHandle::destroyForcibly
        );

        process.destroyForcibly();
    }

    static String run(String name, int trial)
            throws Exception {

        Path log = OUT.resolve(
            name + "-trial" + trial + ".log"
        );

        ProcessBuilder builder = new ProcessBuilder(
            javaExe(),
            "-cp",
            System.getProperty("java.class.path"),
            "edu.project.stream." + name
        );

        builder.redirectErrorStream(true);
        builder.redirectOutput(log.toFile());

        long start = System.nanoTime();

        Process process = builder.start();

        int sampleStart = samples.size();

        try {

            if (!process.waitFor(90, TimeUnit.SECONDS)) {

                terminate(process);

                throw new IllegalStateException(
                    "Timed out: " + name
                );
            }

            double elapsed =
                (System.nanoTime() - start) / 1_000_000.0;

            require(
                process.exitValue() == 0,
                name + " exited " + process.exitValue()
            );

            String output = Files.readString(log);

            parse(name, output, trial);

            require(
                samples.size() > sampleStart,
                "No metrics collected"
            );

            runs.add(
                csv(name) + ","
                + trial + ",PASS,"
                + fmt(elapsed) + ","
                + csv(log.toString())
            );

            return String.format(
                Locale.US, "%.1f ms", elapsed
            );

        } catch (Exception ex) {

            while (samples.size() > sampleStart) {

                samples.remove(samples.size() - 1);
            }

            double elapsed =
                (System.nanoTime() - start) / 1_000_000.0;

            runs.add(
                csv(name) + ","
                + trial + ",FAIL,"
                + fmt(elapsed) + ","
                + csv(log.toString())
            );

            throw new IllegalStateException(
                name + " failed; inspect " + log
                + ": " + ex.getMessage(),
                ex
            );

        } finally {

            if (process.isAlive()) {
                terminate(process);
            }
        }
    }

    // ==========================================
    // DESCRIPTIVE STATISTICS
    // ==========================================

    static Stats statistics(List<Double> values) {

        double mean = values.stream()
            .mapToDouble(Double::doubleValue)
            .average()
            .orElseThrow();

        double sumSquared = 0;

        for (double value : values) {

            sumSquared +=
                (value - mean) * (value - mean);
        }

        double sd = values.size() > 1
            ? Math.sqrt(
                sumSquared / (values.size() - 1)
            )
            : Double.NaN;

        return new Stats(
            values.size(),
            mean,
            sd,
            Collections.min(values),
            Collections.max(values)
        );
    }

    static Map<Key, List<Double>> groups() {

        Map<Key, List<Double>> result = new TreeMap<>(
            Comparator.comparing(Key::experiment)
                .thenComparing(Key::scenario)
                .thenComparing(Key::metric)
        );

        for (Sample sample : samples) {

            Key key = new Key(
                sample.experiment(),
                sample.scenario(),
                sample.metric()
            );

            result.computeIfAbsent(
                key,
                ignored -> new ArrayList<>()
            ).add(sample.value());
        }

        return result;
    }

    // ==========================================
    // CSV EXPORT
    // ==========================================

    static void exportCsv() throws IOException {

        List<String> raw = new ArrayList<>();

        raw.add(
            "experiment,scenario,metric,value,trial"
        );

        for (Sample sample : samples) {

            raw.add(
                csv(sample.experiment()) + ","
                + csv(sample.scenario()) + ","
                + csv(sample.metric()) + ","
                + fmt(sample.value()) + ","
                + sample.trial()
            );
        }

        Files.write(
            OUT.resolve("raw_metrics.csv"),
            raw
        );

        List<String> summary = new ArrayList<>();

        summary.add(
            "experiment,scenario,metric,n,"
            + "mean,stdev_sample,min,max"
        );

        for (var entry : groups().entrySet()) {

            Key key = entry.getKey();

            Stats stats =
                statistics(entry.getValue());

            String sd = Double.isNaN(stats.sd())
                ? ""
                : fmt(stats.sd());

            summary.add(
                csv(key.experiment()) + ","
                + csv(key.scenario()) + ","
                + csv(key.metric()) + ","
                + stats.n() + ","
                + fmt(stats.mean()) + ","
                + sd + ","
                + fmt(stats.min()) + ","
                + fmt(stats.max())
            );
        }

        Files.write(
            OUT.resolve("summary_statistics.csv"),
            summary
        );

        List<String> status = new ArrayList<>();

        status.add(
            "experiment,trial,status,wall_clock_ms,log"
        );

        status.addAll(runs);

        Files.write(
            OUT.resolve("run_status.csv"),
            status
        );
    }

    // ==========================================
    // SVG GRAPH GENERATION
    // ==========================================

    static String escape(String value) {

        return value
            .replace("&", "&amp;")
            .replace("<", "&lt;")
            .replace(">", "&gt;");
    }

    static void chart(
        String filename,
        String title,
        String experiment,
        String metric,
        String... scenarios
    ) throws IOException {

        Map<Key, List<Double>> all = groups();

        Map<String, Stats> data =
            new LinkedHashMap<>();

        for (String scenario : scenarios) {

            List<Double> values = all.get(
                new Key(experiment, scenario, metric)
            );

            require(
                values != null && !values.isEmpty(),
                "Missing graph data: "
                + experiment + " "
                + scenario + " " + metric
            );

            data.put(
                scenario,
                statistics(values)
            );
        }

        double maximum = 0;

        for (Stats stats : data.values()) {

            double sd = Double.isNaN(stats.sd())
                ? 0 : stats.sd();

            maximum = Math.max(
                maximum, stats.mean() + sd
            );
        }

        if (maximum == 0) {
            maximum = 1;
        }

        maximum *= 1.15;

        int width = 1150;
        int height = 160 + data.size() * 90;

        double left = 280;
        double plotWidth = 570;

        StringBuilder svg = new StringBuilder();

        svg.append(
            "<svg xmlns=\"http://www.w3.org/2000/svg\""
            + " width=\"" + width + "\""
            + " height=\"" + height + "\""
            + " viewBox=\"0 0 " + width + " "
            + height + "\">"
        );

        svg.append(
            "<rect width=\"100%\" height=\"100%\""
            + " fill=\"white\"/>"
        );

        svg.append(
            "<g font-family=\"Arial\" fill=\"#172b4d\">"
        );

        svg.append(
            "<text x=\"30\" y=\"38\" font-size=\"23\""
            + " font-weight=\"bold\">"
            + escape(title)
            + "</text>"
        );

        int index = 0;

        for (var entry : data.entrySet()) {

            Stats stats = entry.getValue();

            int y = 75 + index++ * 90;

            double sd = Double.isNaN(stats.sd())
                ? 0 : stats.sd();

            double barWidth =
                stats.mean() / maximum * plotWidth;

            double low =
                left + Math.max(0, stats.mean() - sd)
                / maximum * plotWidth;

            double high =
                left + (stats.mean() + sd)
                / maximum * plotWidth;

            svg.append(
                "<text x=\"30\" y=\"" + (y + 22)
                + "\" font-size=\"15\">"
                + escape(entry.getKey())
                + "</text>"
            );

            svg.append(
                "<rect x=\"" + left
                + "\" y=\"" + y
                + "\" width=\"" + fmt(barWidth)
                + "\" height=\"34\" rx=\"4\""
                + " fill=\"#2476a8\"/>"
            );

            if (stats.n() > 1) {

                svg.append(
                    "<line x1=\"" + fmt(low)
                    + "\" x2=\"" + fmt(high)
                    + "\" y1=\"" + (y + 17)
                    + "\" y2=\"" + (y + 17)
                    + "\" stroke=\"#111\""
                    + " stroke-width=\"2\"/>"
                );

                for (double x : new double[]{low, high}) {

                    svg.append(
                        "<line x1=\"" + fmt(x)
                        + "\" x2=\"" + fmt(x)
                        + "\" y1=\"" + (y + 10)
                        + "\" y2=\"" + (y + 24)
                        + "\" stroke=\"#111\""
                        + " stroke-width=\"2\"/>"
                    );
                }
            }

            String label = stats.n() > 1
                ? String.format(
                    Locale.US,
                    "%.2f ± %.2f",
                    stats.mean(),
                    stats.sd()
                )
                : String.format(
                    Locale.US,
                    "%.2f",
                    stats.mean()
                );

            svg.append(
                "<text x=\"865\" y=\"" + (y + 22)
                + "\" font-size=\"15\">"
                + label
                + "</text>"
            );

            svg.append(
                "<text x=\"30\" y=\"" + (y + 44)
                + "\" font-size=\"12\" fill=\"#666\">"
                + "n = " + stats.n()
                + "</text>"
            );
        }

        svg.append(
            "<text x=\"30\" y=\"" + (height - 25)
            + "\" font-size=\"13\" fill=\"#555\">"
            + "Mean ± sample standard deviation; "
            + "lower error bars clipped at zero."
            + "</text></g></svg>"
        );

        Files.writeString(
            OUT.resolve(filename),
            svg.toString()
        );
    }

    // ==========================================
    // RESEARCH GRAPHS
    // ==========================================

    static void exportCharts() throws IOException {

        String[] stragglers = {
            "BASELINE",
            "MODERATE",
            "SEVERE",
            "STALL"
        };

        String[] flow = {
            "MONITOR_ONLY",
            "ADAPTIVE_FLOW_CONTROL"
        };

        String[] alignment = {
            "ALIGNED",
            "UNALIGNED"
        };

        String[] failure = {
            "BASELINE",
            "CRASH_RECOVERY"
        };

        chart(
            "01_recovery_duration.svg",
            "Distributed recovery duration (ms)",
            "RecoveryExperiment",
            "recovery_ms",
            "RECOVERY"
        );

        chart(
            "02_straggler_throughput.svg",
            "Straggler impact on throughput (events/s)",
            "StragglerExperiment",
            "throughput_events_sec",
            stragglers
        );

        chart(
            "03_straggler_checkpoint.svg",
            "Average checkpoint latency (ms)",
            "StragglerExperiment",
            "avg_checkpoint_ms",
            stragglers
        );

        chart(
            "04_straggler_p95.svg",
            "P95 event latency under stragglers (ms)",
            "StragglerExperiment",
            "p95_latency_ms",
            stragglers
        );

        chart(
            "05_flow_latency.svg",
            "Adaptive flow control: average latency (ms)",
            "StragglerDetectionExperiment",
            "avg_event_latency_ms",
            flow
        );

        chart(
            "06_flow_throughput.svg",
            "Adaptive flow control: throughput (events/s)",
            "StragglerDetectionExperiment",
            "throughput_events_sec",
            flow
        );

        chart(
            "07_flow_backlog.svg",
            "Peak outstanding events",
            "StragglerDetectionExperiment",
            "peak_outstanding",
            flow
        );

        chart(
            "08_barrier_span.svg",
            "Barrier arrival span (ms)",
            "BarrierAlignmentExperiment",
            "barrier_span_ms",
            alignment
        );

        chart(
            "09_snapshot_start.svg",
            "Snapshot initiation delay (ms)",
            "BarrierAlignmentExperiment",
            "snapshot_start_ms",
            alignment
        );

        chart(
            "10_alignment_buffer.svg",
            "Maximum buffered sensor readings",
            "BarrierAlignmentExperiment",
            "max_buffered",
            alignment
        );

        chart(
            "11_durable_storage.svg",
            "Durable checkpoint file size (bytes)",
            "DurableMultiInputRecoveryExperiment",
            "checkpoint_bytes",
            alignment
        );

        chart(
            "12_durable_recovery.svg",
            "Durable multi-input recovery duration (ms)",
            "DurableMultiInputRecoveryExperiment",
            "recovery_ms",
            alignment
        );

        chart(
            "13_failure_throughput.svg",
            "Checkpoint failure: throughput (events/s)",
            "CheckpointFailureExperiment",
            "throughput_events_sec",
            failure
        );

        chart(
            "14_failure_elapsed.svg",
            "Checkpoint failure: execution time (ms)",
            "CheckpointFailureExperiment",
            "elapsed_ms",
            failure
        );
    }

    // ==========================================
    // ENVIRONMENT INFORMATION
    // ==========================================

    static void exportEnvironment() throws IOException {

        String info =
            "Sensor repeated-run benchmark\n"
            + "Timestamp: " + Instant.now() + "\n"
            + "Java: "
            + System.getProperty("java.version") + "\n"
            + "OS: "
            + System.getProperty("os.name") + "\n"
            + "OS version: "
            + System.getProperty("os.version") + "\n"
            + "Architecture: "
            + System.getProperty("os.arch") + "\n"
            + "Available processors: "
            + Runtime.getRuntime().availableProcessors()
            + "\n";

        Files.writeString(
            OUT.resolve("environment.txt"),
            info
        );
    }

    static void exportReadme(int trials)
            throws IOException {

        Files.writeString(
            OUT.resolve("README.txt"),
            """
            SENSOR REPEATED-RUN BENCHMARK

            Each experiment runs in an independent JVM.
            Trials execute sequentially on the same machine.

            All numerical samples are extracted from
            actual experiment output.

            raw_metrics.csv:
              Individual trial measurements.

            summary_statistics.csv:
              Sample count, mean, sample standard deviation,
              minimum and maximum.

            run_status.csv:
              Execution status and top-level runtime.

            SVG charts:
              Mean and sample standard deviation.
              Standard deviation is not a confidence interval.
              SD is unavailable for single-trial runs.

            P95 and P99 summaries are averages of
            per-trial percentiles, not pooled percentiles.

            JVM startup, scheduling, filesystem caching,
            fixed scenario order and background load
            may influence performance measurements.

            Snapshot initiation delay is different
            from barrier arrival span.

            Serialized payload size is different
            from durable checkpoint file size.

            Flow-control latency excludes waiting
            before source submission.

            Recovery timing definitions differ
            between individual experiments.

            Deterministic adaptive checkpointing simulations,
            domino-effect models and communication-induced
            checkpoint models are excluded from measured
            performance benchmarks.

            Process-crash recovery is tested.
            Power-loss durability is not established.

            """ + "\nRequested trials: " + trials
        );
    }

    // ==========================================
    // MAIN
    // ==========================================

    public static void main(String[] args)
            throws Exception {

        int trials = args.length == 0
            ? 5
            : Integer.parseInt(args[0]);

        require(
            trials >= 1 && trials <= 30,
            "Trials must be between 1 and 30"
        );

        Files.createDirectories(OUT);

        exportEnvironment();
        exportReadme(trials);

        System.out.println(
            "STAGE 13: SENSOR REPEATED BENCHMARKS"
        );

        System.out.println(
            "Trials per experiment: " + trials
        );

        System.out.println(
            "Experiment classes: " + EXPERIMENTS.length
        );

        System.out.println(
            "Expected executions: "
            + trials * EXPERIMENTS.length
        );

        System.out.println(
            "Output directory: " + OUT.toAbsolutePath()
        );

        try {

            for (int trial = 1; trial <= trials; trial++) {

                for (String experiment : EXPERIMENTS) {

                    System.out.printf(
                        "Trial %d/%d %-40s ",
                        trial, trials, experiment
                    );

                    System.out.flush();

                    System.out.println(
                        run(experiment, trial) + " PASS"
                    );

                    // Preserve successful measurements
                    // immediately after each execution.

                    exportCsv();
                }
            }

            require(
                runs.size() == trials * EXPERIMENTS.length,
                "Incomplete benchmark execution"
            );

            for (var entry : groups().entrySet()) {

                require(
                    entry.getValue().size() == trials,
                    "Incomplete metric group: "
                    + entry.getKey()
                );
            }

            exportCharts();

            System.out.println(
                "\nSTAGE 13 COMPLETE: "
                + runs.size()
                + " EXPERIMENT EXECUTIONS PASS"
            );

            System.out.println(
                "Raw metric samples: " + samples.size()
            );

            System.out.println(
                "Metric groups: " + groups().size()
            );

            System.out.println(
                "CSV results, logs and 14 SVG graphs: "
                + OUT.toAbsolutePath()
            );

        } catch (Exception ex) {

            exportCsv();

            Files.writeString(
                OUT.resolve("FAILED.txt"),
                ex.toString() + "\n"
            );

            System.err.println(
                "BENCHMARK FAILED: " + ex.getMessage()
            );

            throw ex;
        }
    }
}