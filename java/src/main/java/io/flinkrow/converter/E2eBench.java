/*
 * Copyright 2026 Sergey Sokolov
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.flinkrow.converter;

import java.io.IOException;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Properties;
import org.apache.flink.runtime.util.EnvironmentInformation;

/** SF10 benchmark driver: timed Flink job, then untimed independent comparison. */
public final class E2eBench {
    private E2eBench() {}

    record Options(
            Path input,
            Path output,
            Path report,
            boolean validation,
            int warmups,
            long expectedRows,
            String profileMode,
            Path profileOutput,
            PipelineOptions pipelineOptions) {}

    public static void main(String[] args) throws Exception {
        Options options = parseOptions(args);
        Path input = options.input();
        Path output = options.output();
        Path report = options.report();
        boolean validation = options.validation();
        int warmups = options.warmups();
        long expectedRows = options.expectedRows();
        PipelineOptions pipelineOptions = options.pipelineOptions();
        if (!Files.isRegularFile(input)) {
            throw new IllegalArgumentException("benchmark input is missing: " + input);
        }
        validateInput(input, expectedRows);
        for (int i = 0; i < warmups; i++) {
            E2eJob.run(
                    input.toString(),
                    output.resolveSibling(output.getFileName() + ".warmup-" + i).toString(),
                    expectedRows,
                    validation,
                    true,
                    pipelineOptions);
        }

        ProfilerController profiler =
                new ProfilerController(options.profileMode(), options.profileOutput());
        E2eJob.Result result;
        long gcCollectionsBefore = gcCollections();
        long gcMillisBefore = gcMillis();
        profiler.beforeMeasuredJob();
        try {
            result =
                    E2eJob.run(
                            input.toString(),
                            output.toString(),
                            expectedRows,
                            validation,
                            true,
                            pipelineOptions);
        } finally {
            profiler.afterMeasuredJob();
        }
        long peakRssBytes = peakRssBytes();
        long gcCollections = gcCollections() - gcCollectionsBefore;
        long gcMillis = gcMillis() - gcMillisBefore;
        long compareStarted = System.nanoTime();
        runComparator(input, output);
        long compareNanos = System.nanoTime() - compareStarted;

        Properties values = new Properties();
        values.setProperty("implementation", "flink-jni-rust");
        values.setProperty("mode", validation ? "validation" : "lean");
        values.setProperty("warmups", Integer.toString(warmups));
        values.setProperty("input", input.toString());
        values.setProperty("output", output.toString());
        values.setProperty("inputBytes", Long.toString(Files.size(input)));
        values.setProperty("inputSha256", sha256(input));
        values.setProperty("outputBytes", Long.toString(Files.size(output)));
        values.setProperty("rows", Long.toString(result.rows()));
        values.setProperty("expectedRows", Long.toString(expectedRows));
        values.setProperty("pages", Long.toString(result.pages()));
        values.setProperty("payloadBytes", Long.toString(result.payloadBytes()));
        values.setProperty("runtimeMillis", Long.toString(result.runtimeMillis()));
        values.setProperty(
                "rowsPerSecond",
                Double.toString(result.rows() * 1000.0 / Math.max(1, result.runtimeMillis())));
        values.setProperty(
                "inputMiBPerSecond",
                Double.toString(
                        Files.size(input) * 1000.0
                                / (1024.0 * 1024.0 * Math.max(1, result.runtimeMillis()))));
        values.setProperty(
                "payloadMiBPerSecond",
                Double.toString(
                        result.payloadBytes() * 1000.0
                                / (1024.0 * 1024.0 * Math.max(1, result.runtimeMillis()))));
        values.setProperty("sourceFillCalls", Long.toString(result.pages() + 1));
        values.setProperty("sinkWriteCalls", Long.toString(result.pages()));
        values.setProperty("dataJniCalls", Long.toString(result.pages() * 2 + 1));
        values.setProperty("sourceFillNanos", Long.toString(result.sourceFillNanos()));
        values.setProperty("sourceCollectNanos", Long.toString(result.sourceCollectNanos()));
        values.setProperty("sinkCopyNanos", Long.toString(result.sinkCopyNanos()));
        values.setProperty("sinkJniNanos", Long.toString(result.sinkJniNanos()));
        values.setProperty("compareNanos", Long.toString(compareNanos));
        values.setProperty("peakRssBytes", Long.toString(peakRssBytes));
        values.setProperty("gcCollections", Long.toString(gcCollections));
        values.setProperty("gcMillis", Long.toString(gcMillis));
        values.setProperty("profileMode", profiler.mode());
        values.setProperty("profileStatus", profiler.status());
        if (profiler.output() != null) {
            values.setProperty("profileOutput", profiler.output().toString());
        }
        if (profiler.outputBytes() >= 0) {
            values.setProperty("profileOutputBytes", Long.toString(profiler.outputBytes()));
        }
        if (profiler.error() != null) {
            values.setProperty("profileError", profiler.error());
        }
        values.setProperty("pageBytes", Integer.toString(pipelineOptions.pageBytes()));
        values.setProperty("readerBatchRows", Integer.toString(pipelineOptions.readerBatchRows()));
        values.setProperty("writerBatchRows", Integer.toString(pipelineOptions.writerBatchRows()));
        values.setProperty("writerCompression", "UNCOMPRESSED");
        values.setProperty(
                "writerMaxRowGroupRows", Integer.toString(pipelineOptions.maxRowGroupRows()));
        values.setProperty(
                "writerMaxRowGroupBytes", Long.toString(pipelineOptions.maxRowGroupBytes()));
        values.setProperty("writerDictionaryPolicy", pipelineOptions.dictionaryPolicy());
        values.setProperty("kernelMode", pipelineOptions.kernelMode());
        values.setProperty("readAhead", Boolean.toString(pipelineOptions.readAhead()));
        values.setProperty("environmentParallelism", "2");
        values.setProperty("sourceParallelism", "1");
        values.setProperty("sinkParallelism", "1");
        values.setProperty("flinkVersion", EnvironmentInformation.getVersion());
        values.setProperty("flinkRelease", EnvironmentInformation.getVersion());
        values.setProperty("generatorVersion", "tpchgen-cli 2.0.2");
        values.setProperty("rustProfile", "release");
        values.setProperty("javaVersion", System.getProperty("java.version"));
        values.setProperty("jvmArguments", ManagementFactory.getRuntimeMXBean().getInputArguments().toString());
        values.setProperty("jvmMaxHeapBytes", Long.toString(Runtime.getRuntime().maxMemory()));
        values.setProperty(
                "garbageCollectors",
                ManagementFactory.getGarbageCollectorMXBeans().stream()
                        .map(bean -> bean.getName())
                        .toList()
                        .toString());
        values.setProperty("os", System.getProperty("os.name") + " " + System.getProperty("os.version"));
        values.setProperty("architecture", System.getProperty("os.arch"));
        values.setProperty(
                "availableProcessors", Integer.toString(Runtime.getRuntime().availableProcessors()));
        optionalFileProperty(
                values,
                "cpuScalingDriver",
                Path.of("/sys/devices/system/cpu/cpu0/cpufreq/scaling_driver"));
        optionalFileProperty(
                values,
                "cpuScalingGovernor",
                Path.of("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"));
        optionalFileProperty(
                values,
                "cpuScalingFrequencyKHz",
                Path.of("/sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq"));
        Files.createDirectories(report.getParent());
        try (OutputStream stream = Files.newOutputStream(report)) {
            values.store(stream, "flink-row-converter benchmark");
        }
        System.out.println("benchmark report written to " + report);
    }

    static Options parseOptions(String[] args) {
        if (args.length < 4) {
            throw new IllegalArgumentException(
                    "usage: E2eBench <input.parquet> <output.parquet> <report.properties> "
                            + "(--lean|--validation) [warmups] "
                            + "[--profile off|async-cpu|async-alloc|native-mem] [--profile-out <profile.html>] "
                            + "[--reader-batch-rows N] [--writer-batch-rows N] [--page-bytes N] "
                            + "[--max-row-group-rows N] [--max-row-group-bytes N] "
                            + "[--dictionary-policy default|off|adaptive] [--kernel scalar|auto|avx2] "
                            + "[--read-ahead true|false] [--expected-rows N]");
        }
        Path input = Path.of(args[0]).toAbsolutePath();
        Path output = Path.of(args[1]).toAbsolutePath();
        Path report = Path.of(args[2]).toAbsolutePath();
        boolean validation =
                switch (args[3]) {
                    case "--lean" -> false;
                    case "--validation" -> true;
                    default -> throw new IllegalArgumentException("mode must be --lean or --validation");
                };
        int index = 4;
        int warmups = 0;
        if (index < args.length && !args[index].startsWith("--")) {
            warmups = Integer.parseInt(args[index++]);
            if (warmups < 0) {
                throw new IllegalArgumentException("warmups must be non-negative");
            }
        }
        String profileMode = ProfilerController.OFF;
        Path profileOutput = null;
        boolean profileSeen = false;
        boolean profileOutputSeen = false;
        PipelineOptions defaults = PipelineOptions.DEFAULT;
        int readerBatchRows = defaults.readerBatchRows();
        int writerBatchRows = defaults.writerBatchRows();
        int pageBytes = defaults.pageBytes();
        int maxRowGroupRows = defaults.maxRowGroupRows();
        long maxRowGroupBytes = defaults.maxRowGroupBytes();
        String dictionaryPolicy = defaults.dictionaryPolicy();
        String kernelMode = defaults.kernelMode();
        boolean readAhead = defaults.readAhead();
        long expectedRows = 59_986_052L;
        while (index < args.length) {
            String option = args[index++];
            if (index >= args.length) {
                throw new IllegalArgumentException("missing value for " + option);
            }
            String value = args[index++];
            switch (option) {
                case "--profile" -> {
                    if (profileSeen) {
                        throw new IllegalArgumentException("--profile specified more than once");
                    }
                    profileMode = ProfilerController.validateMode(value);
                    profileSeen = true;
                }
                case "--profile-out" -> {
                    if (profileOutputSeen) {
                        throw new IllegalArgumentException("--profile-out specified more than once");
                    }
                    profileOutput = Path.of(value).toAbsolutePath();
                    profileOutputSeen = true;
                }
                case "--reader-batch-rows" -> readerBatchRows = positiveInt(option, value);
                case "--writer-batch-rows" -> writerBatchRows = positiveInt(option, value);
                case "--page-bytes" -> pageBytes = positiveInt(option, value);
                case "--max-row-group-rows" -> maxRowGroupRows = positiveInt(option, value);
                case "--max-row-group-bytes" -> maxRowGroupBytes = nonNegativeLong(option, value);
                case "--dictionary-policy" -> dictionaryPolicy = value;
                case "--kernel" -> kernelMode = value;
                case "--read-ahead" -> readAhead = strictBoolean(option, value);
                case "--expected-rows" -> expectedRows = positiveLong(option, value);
                default -> throw new IllegalArgumentException("unknown benchmark option " + option);
            }
        }
        if (!ProfilerController.OFF.equals(profileMode) && profileOutput == null) {
            profileOutput =
                    report.resolveSibling(report.getFileName().toString() + "." + profileMode + ".html");
        }
        if (ProfilerController.OFF.equals(profileMode) && profileOutput != null) {
            throw new IllegalArgumentException("--profile-out requires an active --profile mode");
        }
        PipelineOptions pipelineOptions =
                new PipelineOptions(
                        readerBatchRows,
                        writerBatchRows,
                        pageBytes,
                        maxRowGroupRows,
                        maxRowGroupBytes,
                        dictionaryPolicy,
                        kernelMode,
                        readAhead);
        return new Options(
                input,
                output,
                report,
                validation,
                warmups,
                expectedRows,
                profileMode,
                profileOutput,
                pipelineOptions);
    }

    private static int positiveInt(String option, String value) {
        int parsed = Integer.parseInt(value);
        if (parsed <= 0) {
            throw new IllegalArgumentException(option + " must be positive");
        }
        return parsed;
    }

    private static long nonNegativeLong(String option, String value) {
        long parsed = Long.parseLong(value);
        if (parsed < 0) {
            throw new IllegalArgumentException(option + " must be non-negative");
        }
        return parsed;
    }

    private static long positiveLong(String option, String value) {
        long parsed = Long.parseLong(value);
        if (parsed <= 0) {
            throw new IllegalArgumentException(option + " must be positive");
        }
        return parsed;
    }

    private static boolean strictBoolean(String option, String value) {
        return switch (value) {
            case "true" -> true;
            case "false" -> false;
            default -> throw new IllegalArgumentException(option + " must be true or false");
        };
    }

    private static long gcCollections() {
        return ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(bean -> Math.max(0, bean.getCollectionCount()))
                .sum();
    }

    private static long gcMillis() {
        return ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(bean -> Math.max(0, bean.getCollectionTime()))
                .sum();
    }

    private static void optionalFileProperty(Properties values, String key, Path path) {
        try {
            if (Files.isRegularFile(path)) {
                values.setProperty(key, Files.readString(path).trim());
            }
        } catch (IOException ignored) {
            // Host diagnostics are best effort and must not invalidate a run.
        }
    }

    static void runComparator(Path input, Path output) throws IOException, InterruptedException {
        String configured = System.getProperty("flink.row.compare.bin");
        Path binary =
                configured == null
                        ? Path.of("..", "target", "release", "examples", "parquet_compare")
                                .toAbsolutePath()
                        : Path.of(configured).toAbsolutePath();
        Process process =
                new ProcessBuilder(binary.toString(), input.toString(), output.toString())
                        .redirectErrorStream(true)
                        .start();
        String comparisonOutput = new String(process.getInputStream().readAllBytes());
        int exit = process.waitFor();
        if (exit != 0) {
            throw new IOException(
                    "parquet comparator exited with status " + exit + ": " + comparisonOutput);
        }
        System.out.print(comparisonOutput);
    }

    static void validateInput(Path input, long expectedRows)
            throws IOException, InterruptedException {
        String configured = System.getProperty("flink.row.inspect.bin");
        Path binary =
                configured == null
                        ? Path.of("..", "target", "release", "examples", "inspect_schema")
                                .toAbsolutePath()
                        : Path.of(configured).toAbsolutePath();
        Process process =
                new ProcessBuilder(binary.toString(), input.toString(), Long.toString(expectedRows))
                        .redirectErrorStream(true)
                        .start();
        String output = new String(process.getInputStream().readAllBytes());
        int exit = process.waitFor();
        if (exit != 0) {
            throw new IOException("input metadata/schema validation failed: " + output);
        }
        System.out.print(output);
    }

    private static String sha256(Path path) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (var input = Files.newInputStream(path)) {
            byte[] buffer = new byte[1024 * 1024];
            int read;
            while ((read = input.read(buffer)) >= 0) {
                digest.update(buffer, 0, read);
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static long peakRssBytes() throws IOException {
        for (String line : Files.readAllLines(Path.of("/proc/self/status"))) {
            if (line.startsWith("VmHWM:")) {
                String[] fields = line.trim().split("\\s+");
                return Long.parseLong(fields[1]) * 1024L;
            }
        }
        return -1;
    }
}
