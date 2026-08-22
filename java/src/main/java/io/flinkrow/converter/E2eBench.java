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

    public static void main(String[] args) throws Exception {
        if (args.length < 4 || args.length > 5) {
            System.err.println(
                    "usage: E2eBench <input.parquet> <output.parquet> <report.properties> (--lean|--validation) [warmups]");
            System.exit(2);
        }
        Path input = Path.of(args[0]).toAbsolutePath();
        Path output = Path.of(args[1]).toAbsolutePath();
        Path report = Path.of(args[2]).toAbsolutePath();
        boolean validation = switch (args[3]) {
            case "--lean" -> false;
            case "--validation" -> true;
            default -> throw new IllegalArgumentException("mode must be --lean or --validation");
        };
        int warmups = args.length == 5 ? Integer.parseInt(args[4]) : 0;
        if (!Files.isRegularFile(input)) {
            throw new IllegalArgumentException("benchmark input is missing: " + input);
        }
        validateInput(input, 59_986_052L);
        for (int i = 0; i < warmups; i++) {
            E2eJob.run(
                    input.toString(),
                    output.resolveSibling(output.getFileName() + ".warmup-" + i).toString(),
                    59_986_052L,
                    validation,
                    true);
        }

        E2eJob.Result result =
                E2eJob.run(input.toString(), output.toString(), 59_986_052L, validation, true);
        long peakRssBytes = peakRssBytes();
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
        values.setProperty("pageBytes", Integer.toString(RowPage.DEFAULT_CAPACITY));
        values.setProperty("readerBatchRows", "1024");
        values.setProperty("writerCompression", "UNCOMPRESSED");
        values.setProperty("writerMaxRowGroupRows", "1048576");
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
        Files.createDirectories(report.getParent());
        try (OutputStream stream = Files.newOutputStream(report)) {
            values.store(stream, "flink-row-converter benchmark");
        }
        System.out.println("benchmark report written to " + report);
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
