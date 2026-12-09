
package edu.project.stream;

import java.io.IOException;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;

public final class IntegratedCheckpointBenchmark {

    private static final int TOTAL_EVENTS = 1000;

    private static final String FAILURE_OFFSETS =
            "173,427,811";

    private static final String[] SCENARIOS = {
            "fixed-stable",
            "adaptive-stable",
            "fixed-failure",
            "adaptive-failure"
    };

    private static final String[] METRICS = {
            "Total events",
            "Completed checkpoints",
            "Worker crashes",
            "Events replayed",
            "Final interval",
            "Average checkpoint duration",
            "Total checkpoint duration",
            "Total checkpoint bytes",
            "Total restart duration",
            "Total replay duration",
            "Total recovery duration",
            "Total elapsed time",
            "Effective throughput"
    };

    private static final Path OUT = Path.of(
            "integrated-benchmark-results",
            Instant.now().toString().replace(":", "-")
    );

    record Sample(
            String scenario,
            int trial,
            String metric,
            double value
    ) {}

    record Stats(
            int n,
            double mean,
            double sd,
            double min,
            double max
    ) {}

    private static final List<Sample> samples =
            new ArrayList<>();

    private static final List<String> statuses =
            new ArrayList<>();

    // ==========================================
    // COMMON UTILITIES
    // ==========================================

    private static String fmt(double value) {
        return String.format(Locale.US, "%.5f", value);
    }

    private static String csv(String value) {
        return "\"" + value.replace("\"", "\"\"") + "\"";
    }

    private static void require(
            boolean condition,
            String message
    ) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    private static String javaExe() {
        return Path.of(
                System.getProperty("java.home"),
                "bin",
                "java"
        ).toString();
    }

    private static void terminate(Process process) {

        List<ProcessHandle> descendants =
                process.descendants().toList();

        descendants.forEach(ProcessHandle::destroyForcibly);

        process.destroyForcibly();
    }

    // ==========================================
    // STATISTICAL CALCULATIONS
    // ==========================================

    private static Stats statistics(List<Double> values) {

        double mean = values.stream()
                .mapToDouble(Double::doubleValue)
                .average()
                .orElseThrow();

        double sumSquared = 0;

        for (double value : values) {
            sumSquared += (value - mean) * (value - mean);
        }

        double sd = values.size() > 1
                ? Math.sqrt(sumSquared / (values.size() - 1))
                : Double.NaN;

        return new Stats(
                values.size(),
                mean,
                sd,
                Collections.min(values),
                Collections.max(values)
        );
    }

    private static List<Double> values(
            String scenario,
            String metric
    ) {
        return samples.stream()
                .filter(s -> s.scenario().equals(scenario))
                .filter(s -> s.metric().equals(metric))
                .map(Sample::value)
                .toList();
    }

    // ==========================================
    // RESULT PARSING AND VALIDATION
    // ==========================================

    private static Map<String, String> parse(String output) {

        String heading = "========== INTEGRATED RESULTS ==========";

        int start = output.lastIndexOf(heading);

        require(start >= 0, "Missing integrated results");

        Map<String, String> result = new LinkedHashMap<>();

        for (String line : output.substring(start).split("\\R")) {

            int separator = line.indexOf(':');

            if (separator < 0) {
                continue;
            }

            String key = line.substring(0, separator).trim();

            String value = line.substring(separator + 1).trim();

            result.put(key, value);
        }

        return result;
    }

    private static double number(
            Map<String, String> result,
            String metric
    ) {
        String raw = result.get(metric);

        require(raw != null, "Missing metric: " + metric);

        double value = Double.parseDouble(
                raw.split("\\s+")[0]
        );

        require(
                Double.isFinite(value) && value >= 0,
                "Invalid metric: " + metric
        );

        return value;
    }

    private static void validate(
            String scenario,
            String output,
            Map<String, String> result
    ) {

        boolean failure = scenario.endsWith("-failure");

        boolean adaptive = scenario.startsWith("adaptive");

        require(
                "PASS".equals(result.get("Correctness")),
                "Final correctness failed"
        );

        require(
                (adaptive ? "ADAPTIVE" : "FIXED")
                        .equals(result.get("Mode")),
                "Unexpected checkpointing mode"
        );

        require(
                output.contains("Final durable state: PASS"),
                "Durable state verification failed"
        );

        for (int worker = 1; worker <= 3; worker++) {

            require(
                    output.contains(
                            "Worker-" + worker + " correctness: PASS"
                    ),
                    "Worker correctness failed: " + worker
            );
        }

        require(
                number(result, "Total events") == TOTAL_EVENTS,
                "Incorrect event count"
        );

        require(
                number(result, "Worker crashes") == (failure ? 3 : 0),
                "Incorrect crash count"
        );

        require(
                output.contains(
                        "Expected final state: count=1000, avg=32.29 C, "
                        + "min=24.50 C, max=45.20 C, highTempCount=166"
                ),
                "Unexpected final temperature aggregate"
        );

        require(
                number(result, "Effective throughput") > 0,
                "Invalid throughput"
        );

        require(
                number(result, "Completed checkpoints") > 0,
                "No completed checkpoints"
        );

        if (!failure) {

            require(
                    number(result, "Events replayed") == 0,
                    "Unexpected replay in stable scenario"
            );
        }

        if (!adaptive) {

            require(
                    number(result, "Completed checkpoints") == 100,
                    "Incorrect fixed checkpoint count"
            );

            require(
                    number(result, "Final interval") == 10,
                    "Incorrect fixed interval"
            );

            if (failure) {

                require(
                        number(result, "Events replayed") == 11,
                        "Incorrect fixed replay count"
                );
            }
        }

        if (adaptive) {

            double interval = number(result, "Final interval");

            require(
                    interval >= 5 && interval <= 20,
                    "Adaptive interval outside permitted range"
            );

            if (failure) {

                require(
                        number(result, "Completed checkpoints") == 72,
                        "Incorrect adaptive checkpoint count"
                );

                require(
                        number(result, "Events replayed") == 37,
                        "Incorrect adaptive replay count"
                );

                require(
                        interval == 17,
                        "Incorrect final adaptive interval"
                );
            }
        }
    }

    // ==========================================
    // EXPERIMENT EXECUTION
    // ==========================================

    private static void run(
            String scenario,
            int trial,
            int order
    ) throws Exception {

        boolean adaptive = scenario.startsWith("adaptive");

        boolean failure = scenario.endsWith("-failure");

        String mode = adaptive ? "ADAPTIVE" : "FIXED";

        String failures = failure ? FAILURE_OFFSETS : "none";

        Path log = OUT.resolve("logs").resolve(
                scenario + "-trial-" + trial + ".log"
        );

        System.out.printf(
                "%nRunning %s | Trial %d | Execution %d%n",
                scenario, trial, order
        );

        long started = System.nanoTime();

        Process process = new ProcessBuilder(
                javaExe(),
                "-cp",
                System.getProperty("java.class.path"),
                "edu.project.stream.CheckpointCoordinator",
                mode,
                Integer.toString(TOTAL_EVENTS),
                "0",
                failures
        )
                .redirectErrorStream(true)
                .redirectOutput(log.toFile())
                .start();

        String status = "FAIL";

        try {

            boolean completed = process.waitFor(
                    90, TimeUnit.SECONDS
            );

            if (!completed) {

                terminate(process);

                process.waitFor(5, TimeUnit.SECONDS);

                throw new IOException(
                        "Experiment timed out: " + scenario
                );
            }

            require(
                    process.exitValue() == 0,
                    "Experiment exited with code "
                            + process.exitValue()
            );

            String output = Files.readString(log);

            Map<String, String> result = parse(output);

            validate(scenario, output, result);

            List<Sample> trialSamples = new ArrayList<>();

            for (String metric : METRICS) {

                trialSamples.add(new Sample(
                        scenario,
                        trial,
                        metric,
                        number(result, metric)
                ));
            }

            samples.addAll(trialSamples);

            status = "PASS";

            System.out.printf(
                    Locale.US,
                    "PASS | Throughput: %.3f events/sec "
                            + "| Checkpoints: %.0f "
                            + "| Replayed: %.0f%n",
                    number(result, "Effective throughput"),
                    number(result, "Completed checkpoints"),
                    number(result, "Events replayed")
            );

        } finally {

            if (process.isAlive()) {
                terminate(process);
            }

            double wallMs =
                    (System.nanoTime() - started) / 1_000_000.0;

            statuses.add(
                    csv(scenario) + ","
                            + trial + ","
                            + order + ","
                            + status + ","
                            + fmt(wallMs) + ","
                            + csv(log.toString())
            );

            exportStatus();
        }
    }

    // ==========================================
    // CSV EXPORTS
    // ==========================================

    private static void exportStatus() throws IOException {

        StringBuilder output = new StringBuilder(
                "scenario,trial,execution_order,status,"
                        + "wall_time_ms,log_file\n"
        );

        for (String status : statuses) {
            output.append(status).append("\n");
        }

        Files.writeString(
                OUT.resolve("run_status.csv"),
                output.toString()
        );
    }

    private static void exportCsv() throws IOException {

        StringBuilder raw = new StringBuilder(
                "scenario,trial,metric,value\n"
        );

        for (Sample sample : samples) {

            raw.append(csv(sample.scenario())).append(",")
                    .append(sample.trial()).append(",")
                    .append(csv(sample.metric())).append(",")
                    .append(fmt(sample.value())).append("\n");
        }

        Files.writeString(
                OUT.resolve("raw_metrics.csv"),
                raw.toString()
        );

        StringBuilder summary = new StringBuilder(
                "scenario,metric,n,mean,sd,min,max\n"
        );

        for (String scenario : SCENARIOS) {

            for (String metric : METRICS) {

                List<Double> data = values(scenario, metric);

                if (data.isEmpty()) {
                    continue;
                }

                Stats stats = statistics(data);

                summary.append(csv(scenario)).append(",")
                        .append(csv(metric)).append(",")
                        .append(stats.n()).append(",")
                        .append(fmt(stats.mean())).append(",")
                        .append(fmt(stats.sd())).append(",")
                        .append(fmt(stats.min())).append(",")
                        .append(fmt(stats.max())).append("\n");
            }
        }

        Files.writeString(
                OUT.resolve("summary_statistics.csv"),
                summary.toString()
        );
    }

    // ==========================================
    // SVG CHART GENERATION
    // ==========================================

    private static String escape(String value) {

        return value.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;");
    }

    private static void chart(
            String filename,
            String title,
            String metric,
            String unit
    ) throws IOException {

        Map<String, Stats> data = new LinkedHashMap<>();

        double maximum = 0;

        for (String scenario : SCENARIOS) {

            Stats stats = statistics(values(scenario, metric));

            data.put(scenario, stats);

            double sd = Double.isNaN(stats.sd())
                    ? 0 : stats.sd();

            maximum = Math.max(
                    maximum, stats.mean() + sd
            );
        }

        maximum = maximum > 0 ? maximum * 1.25 : 1;

        int width = 900;
        int height = 550;

        double top = 85;
        double bottom = 420;
        double plotHeight = bottom - top;

        StringBuilder svg = new StringBuilder();

        svg.append("""
                <svg xmlns="http://www.w3.org/2000/svg"
                     width="900" height="550"
                     viewBox="0 0 900 550">
                <rect width="900" height="550" fill="white"/>
                <g font-family="Arial, sans-serif">
                """);

        svg.append(String.format(
                Locale.US,
                "<text x='450' y='35' text-anchor='middle' "
                        + "font-size='23' font-weight='bold'>%s</text>%n",
                escape(title)
        ));

        svg.append(
                "<text x='450' y='60' text-anchor='middle' "
                        + "font-size='13' fill='#555'>"
                        + "Mean +/- sample standard deviation"
                        + "</text>\n"
        );

        for (int i = 0; i <= 5; i++) {

            double value = maximum * i / 5.0;

            double y = bottom - plotHeight * i / 5.0;

            svg.append(String.format(
                    Locale.US,
                    "<line x1='90' y1='%.2f' x2='860' y2='%.2f' "
                            + "stroke='#dddddd'/>%n",
                    y, y
            ));

            svg.append(String.format(
                    Locale.US,
                    "<text x='80' y='%.2f' text-anchor='end' "
                            + "font-size='12'>%.1f</text>%n",
                    y + 4, value
            ));
        }

        svg.append(String.format(
                Locale.US,
                "<text transform='translate(22,250) rotate(-90)' "
                        + "text-anchor='middle' font-size='14'>%s</text>%n",
                escape(unit)
        ));

        int index = 0;

        for (Map.Entry<String, Stats> entry : data.entrySet()) {

            String scenario = entry.getKey();

            Stats stats = entry.getValue();

            double x = 185 + index * 190;

            double barHeight =
                    stats.mean() / maximum * plotHeight;

            double y = bottom - barHeight;

            double sd = Double.isNaN(stats.sd())
                    ? 0 : stats.sd();

            double upper = bottom
                    - (stats.mean() + sd) / maximum * plotHeight;

            double lower = bottom
                    - Math.max(0, stats.mean() - sd)
                    / maximum * plotHeight;

            String color = scenario.startsWith("fixed")
                    ? "#4C78A8" : "#2A9D8F";

            svg.append(String.format(
                    Locale.US,
                    "<rect x='%.2f' y='%.2f' width='95' "
                            + "height='%.2f' fill='%s'/>%n",
                    x - 47.5, y, barHeight, color
            ));

            svg.append(String.format(
                    Locale.US,
                    "<line x1='%.2f' y1='%.2f' "
                            + "x2='%.2f' y2='%.2f' "
                            + "stroke='#222' stroke-width='2'/>%n",
                    x, upper, x, lower
            ));

            for (double cap : new double[]{upper, lower}) {

                svg.append(String.format(
                        Locale.US,
                        "<line x1='%.2f' y1='%.2f' "
                                + "x2='%.2f' y2='%.2f' "
                                + "stroke='#222' stroke-width='2'/>%n",
                        x - 9, cap, x + 9, cap
                ));
            }

            svg.append(String.format(
                    Locale.US,
                    "<text x='%.2f' y='%.2f' "
                            + "text-anchor='middle' font-size='13' "
                            + "font-weight='bold'>%.2f</text>%n",
                    x, upper - 9, stats.mean()
            ));

            String[] labels = scenario.split("-");

            svg.append(String.format(
                    Locale.US,
                    "<text x='%.2f' y='445' "
                            + "text-anchor='middle' font-size='14'>%s</text>%n",
                    x, labels[0]
            ));

            svg.append(String.format(
                    Locale.US,
                    "<text x='%.2f' y='464' "
                            + "text-anchor='middle' font-size='13'>%s</text>%n",
                    x, labels[1]
            ));

            svg.append(String.format(
                    Locale.US,
                    "<text x='%.2f' y='485' "
                            + "text-anchor='middle' font-size='11' "
                            + "fill='#666'>n=%d</text>%n",
                    x, stats.n()
            ));

            index++;
        }

        svg.append("""
                <line x1="90" y1="420" x2="860" y2="420"
                      stroke="#333"/>
                <line x1="90" y1="85" x2="90" y2="420"
                      stroke="#333"/>
                <text x="450" y="525" text-anchor="middle"
                      font-size="12" fill="#555">
                    Fixed vs. Adaptive | 1,000 sensor readings per run
                </text>
                </g>
                </svg>
                """);

        Files.writeString(
                OUT.resolve("charts").resolve(filename),
                svg.toString()
        );
    }

    private static void exportCharts() throws IOException {

        chart(
                "01_throughput.svg",
                "Effective Throughput",
                "Effective throughput",
                "Events/sec"
        );

        chart(
                "02_elapsed_time.svg",
                "Total Execution Time",
                "Total elapsed time",
                "Milliseconds"
        );

        chart(
                "03_checkpoint_count.svg",
                "Completed Checkpoints",
                "Completed checkpoints",
                "Checkpoints"
        );

        chart(
                "04_checkpoint_overhead.svg",
                "Total Checkpoint Overhead",
                "Total checkpoint duration",
                "Milliseconds"
        );

        chart(
                "05_checkpoint_latency.svg",
                "Average Checkpoint Duration",
                "Average checkpoint duration",
                "Milliseconds"
        );

        chart(
                "06_checkpoint_storage.svg",
                "Checkpoint Storage Requirements",
                "Total checkpoint bytes",
                "Bytes"
        );

        chart(
                "07_replayed_events.svg",
                "Replayed Sensor Readings",
                "Events replayed",
                "Events"
        );

        chart(
                "08_recovery_duration.svg",
                "Total Recovery Duration",
                "Total recovery duration",
                "Milliseconds"
        );

        chart(
                "09_restart_duration.svg",
                "Total Cluster Restart Duration",
                "Total restart duration",
                "Milliseconds"
        );

        chart(
                "10_replay_duration.svg",
                "Total Event Replay Duration",
                "Total replay duration",
                "Milliseconds"
        );
    }

    // ==========================================
    // EXPERIMENT DOCUMENTATION
    // ==========================================

    private static void exportEnvironment()
            throws IOException {

        String environment = """
                Java version: %s
                Java vendor: %s
                JVM: %s
                Operating system: %s
                OS version: %s
                Architecture: %s
                Available processors: %d
                Benchmark timestamp: %s
                """.formatted(
                System.getProperty("java.version"),
                System.getProperty("java.vendor"),
                System.getProperty("java.vm.name"),
                System.getProperty("os.name"),
                System.getProperty("os.version"),
                System.getProperty("os.arch"),
                Runtime.getRuntime().availableProcessors(),
                Instant.now()
        );

        Files.writeString(
                OUT.resolve("environment.txt"),
                environment
        );
    }

    private static void exportReadme(int trials)
            throws IOException {

        String readme = """
                INTEGRATED CHECKPOINT BENCHMARK

                Workload:
                  1000 deterministic temperature readings
                  Three worker JVMs and one source JVM
                  TCP communication over localhost
                  Shared local checkpoint filesystem

                Policies:
                  FIXED: checkpoint every 10 events
                  ADAPTIVE: initial interval 10
                  Minimum interval 5
                  Maximum interval 20

                Failure scenarios:
                  Stable: no injected failures
                  Failure: Worker-2 crashes at 173, 427, 811

                Trials per scenario: %d
                Planned executions: %d

                Execution methodology:
                  Sequential experiment execution
                  Alternating scenario order between trials
                  Fresh JVM processes and checkpoint directories
                  Identical deterministic input across policies
                  Zero intentional source delay

                Correctness:
                  All three worker states must pass verification
                  Final durable checkpoint must pass verification
                  Expected crash and replay counts are checked
                  Final temperature aggregate is checked

                Statistics:
                  Arithmetic mean
                  Sample standard deviation
                  Minimum and maximum
                  Error bars represent sample standard deviation,
                  not confidence intervals.

                Metric definitions:
                  Throughput = original events / elapsed seconds
                  Elapsed time includes cluster startup and verification
                  Checkpoint bytes include worker snapshot files only
                  Recovery includes termination, restart and replay
                  Recovery and replay durations are zero in stable runs

                Limitations:
                  Single physical machine
                  Controlled process failures at event boundaries
                  No coordinator or physical machine failure
                  No power-loss durability evaluation
                  Synthetic deterministic sensor workload
                  JVM startup, logging, filesystem caching and OS
                  scheduling may influence measurements
                  Five trials provide descriptive statistics only
                  Final correctness does not verify external side effects

                Files:
                  raw_metrics.csv
                  summary_statistics.csv
                  run_status.csv
                  environment.txt
                  logs/
                  charts/
                """.formatted(trials, trials * SCENARIOS.length);

        Files.writeString(
                OUT.resolve("README.txt"),
                readme
        );
    }

    // ==========================================
    // MAIN BENCHMARK
    // ==========================================

    public static void main(String[] args) throws Exception {

        int trials = args.length > 0
                ? Integer.parseInt(args[0]) : 5;

        require(trials >= 1, "At least one trial is required");

        Files.createDirectories(OUT.resolve("logs"));
        Files.createDirectories(OUT.resolve("charts"));

        exportEnvironment();
        exportReadme(trials);

        System.out.println("INTEGRATED CHECKPOINT BENCHMARK");
        System.out.println("Trials per scenario: " + trials);
        System.out.println("Total executions: " + trials * 4);
        System.out.println("Output: " + OUT.toAbsolutePath());

        int order = 0;

        try {

            for (int trial = 1; trial <= trials; trial++) {

                List<String> scenarios = new ArrayList<>(
                        Arrays.asList(SCENARIOS)
                );

                if (trial % 2 == 0) {
                    Collections.reverse(scenarios);
                }

                for (String scenario : scenarios) {

                    run(scenario, trial, ++order);

                    exportCsv();

                    Thread.sleep(250);
                }
            }

            exportCharts();

            require(
                    statuses.size() == trials * 4,
                    "Incomplete benchmark execution"
            );

            System.out.println(
                    "\n========== BENCHMARK COMPLETE =========="
            );

            System.out.println(
                    "Successful executions: " + statuses.size()
                            + "/" + trials * 4
            );

            System.out.println(
                    "Raw metric samples: " + samples.size()
            );

            System.out.println("Correctness: PASS");

            System.out.println(
                    "Results: " + OUT.toAbsolutePath()
            );

        } finally {

            exportCsv();
            exportStatus();
        }
    }
}
