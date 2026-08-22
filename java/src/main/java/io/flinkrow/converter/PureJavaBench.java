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

/** SF10 benchmark driver for the pure Flink/Java Parquet baseline. */
public final class PureJavaBench {
    private static final long EXPECTED_ROWS = 59_986_052L;

    private PureJavaBench() {}

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4) {
            System.err.println(
                    "usage: PureJavaBench <input.parquet> <output-directory> <report.properties> [warmups]");
            System.exit(2);
        }
        Path input = Path.of(args[0]).toAbsolutePath();
        Path outputDirectory = Path.of(args[1]).toAbsolutePath();
        Path report = Path.of(args[2]).toAbsolutePath();
        int warmups = args.length == 4 ? Integer.parseInt(args[3]) : 0;
        if (!Files.isRegularFile(input)) {
            throw new IllegalArgumentException("benchmark input is missing: " + input);
        }
        E2eBench.validateInput(input, EXPECTED_ROWS);

        for (int i = 0; i < warmups; i++) {
            Path warmup =
                    outputDirectory.resolveSibling(outputDirectory.getFileName() + ".warmup-" + i);
            PureJavaFlinkJob.run(input.toString(), warmup.toString());
        }

        PureJavaFlinkJob.Result result =
                PureJavaFlinkJob.run(input.toString(), outputDirectory.toString());
        long peakRssBytes = peakRssBytes();
        long compareStarted = System.nanoTime();
        E2eBench.runComparator(input, result.outputFile());
        long compareNanos = System.nanoTime() - compareStarted;

        Properties values = new Properties();
        values.setProperty("implementation", "pure-flink-java");
        values.setProperty("mode", "lean");
        values.setProperty("warmups", Integer.toString(warmups));
        values.setProperty("input", input.toString());
        values.setProperty("outputDirectory", outputDirectory.toString());
        values.setProperty("output", result.outputFile().toString());
        values.setProperty("inputBytes", Long.toString(Files.size(input)));
        values.setProperty("inputSha256", sha256(input));
        values.setProperty("outputBytes", Long.toString(Files.size(result.outputFile())));
        values.setProperty("rows", Long.toString(EXPECTED_ROWS));
        values.setProperty("runtimeMillis", Long.toString(result.runtimeMillis()));
        values.setProperty(
                "rowsPerSecond",
                Double.toString(EXPECTED_ROWS * 1000.0 / Math.max(1, result.runtimeMillis())));
        values.setProperty(
                "inputMiBPerSecond",
                Double.toString(
                        Files.size(input) * 1000.0
                                / (1024.0 * 1024.0 * Math.max(1, result.runtimeMillis()))));
        values.setProperty("compareNanos", Long.toString(compareNanos));
        values.setProperty("peakRssBytes", Long.toString(peakRssBytes));
        values.setProperty("readerBatchRows", Integer.toString(PureJavaFlinkJob.READER_BATCH_ROWS));
        values.setProperty("writerCompression", "UNCOMPRESSED");
        values.setProperty(
                "writerRowGroupBytes", Integer.toString(PureJavaFlinkJob.WRITER_ROW_GROUP_BYTES));
        values.setProperty("environmentParallelism", "2");
        values.setProperty("sourceParallelism", "1");
        values.setProperty("sinkParallelism", "1");
        values.setProperty("flinkVersion", EnvironmentInformation.getVersion());
        values.setProperty("flinkRelease", EnvironmentInformation.getVersion());
        values.setProperty("generatorVersion", "tpchgen-cli 2.0.2");
        values.setProperty("javaVersion", System.getProperty("java.version"));
        values.setProperty(
                "jvmArguments", ManagementFactory.getRuntimeMXBean().getInputArguments().toString());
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
            values.store(stream, "pure Flink Java lineitem benchmark");
        }
        System.out.println("benchmark report written to " + report);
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
