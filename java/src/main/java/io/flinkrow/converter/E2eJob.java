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
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;

/** Local Flink job wiring for the standalone lineitem round trip. */
public final class E2eJob {
    private E2eJob() {}

    public record Result(
            long rows,
            long pages,
            long payloadBytes,
            long javaSourceChecksum,
            long rustSourceChecksum,
            long javaSinkChecksum,
            long rustSinkChecksum,
            long sourceFillNanos,
            long sourceCollectNanos,
            long sinkCopyNanos,
            long sinkJniNanos,
            long runtimeMillis) {}

    public static String bootstrapSchema(String input, boolean validation) {
        long reader = NativeRowCodec.openReader(input, validation);
        try {
            return SchemaDescriptor.parse(NativeRowCodec.readerSchemaDescriptor(reader)).canonical();
        } finally {
            NativeRowCodec.closeReader(reader);
        }
    }

    public static StreamExecutionEnvironment topology(
            String input, String output, String descriptor, boolean validation, boolean objectReuse) {
        return topology(input, output, descriptor, validation, objectReuse, PipelineOptions.DEFAULT);
    }

    public static StreamExecutionEnvironment topology(
            String input,
            String output,
            String descriptor,
            boolean validation,
            boolean objectReuse,
            PipelineOptions options) {
        SchemaDescriptor schema = SchemaDescriptor.parse(descriptor);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(2);
        env.setParallelism(2);
        if (objectReuse) {
            env.getConfig().enableObjectReuse();
        } else {
            env.getConfig().disableObjectReuse();
        }
        @SuppressWarnings("deprecation")
        DataStream<RowData> source =
                env.addSource(new NativeParquetSource(input, descriptor, validation, options))
                        .name("native-lineitem-source")
                        .uid("native-lineitem-source")
                        .setParallelism(1)
                        .returns(InternalTypeInfo.of(schema.rowType()));
        source.rebalance()
                .sinkTo(new NativeParquetSink(output, descriptor, validation, options))
                .name("native-lineitem-sink")
                .uid("native-lineitem-sink")
                .setParallelism(1);
        return env;
    }

    public static JobGraph jobGraph(
            String input, String output, String descriptor, boolean validation, boolean objectReuse) {
        return topology(input, output, descriptor, validation, objectReuse).getStreamGraph().getJobGraph();
    }

    public static Result run(
            String input, String output, long expectedRows, boolean validation, boolean objectReuse)
            throws Exception {
        return run(input, output, expectedRows, validation, objectReuse, PipelineOptions.DEFAULT);
    }

    public static Result run(
            String input,
            String output,
            long expectedRows,
            boolean validation,
            boolean objectReuse,
            PipelineOptions options)
            throws Exception {
        String descriptor = bootstrapSchema(input, validation);
        JobExecutionResult execution =
                topology(input, output, descriptor, validation, objectReuse, options)
                        .execute("flink-row-converter-lineitem");
        long sourceRows = accumulator(execution, NativeParquetSource.ROWS);
        long sourcePages = accumulator(execution, NativeParquetSource.PAGES);
        long sourceBytes = accumulator(execution, NativeParquetSource.PAYLOAD_BYTES);
        long sourceFillNanos = accumulator(execution, NativeParquetSource.FILL_NANOS);
        long sourceCollectNanos = accumulator(execution, NativeParquetSource.COLLECT_NANOS);
        long javaSource = validation ? accumulator(execution, NativeParquetSource.JAVA_CHECKSUM) : 0;
        long rustSource = validation ? accumulator(execution, NativeParquetSource.RUST_CHECKSUM) : 0;
        Properties sink = readStats(output);
        long sinkRows = Long.parseLong(sink.getProperty("rows"));
        long sinkPages = Long.parseLong(sink.getProperty("pages"));
        long sinkBytes = Long.parseLong(sink.getProperty("payloadBytes"));
        long javaSink = Long.parseUnsignedLong(sink.getProperty("javaChecksum"));
        long rustSink = Long.parseUnsignedLong(sink.getProperty("rustChecksum"));
        long sinkCopyNanos = Long.parseLong(sink.getProperty("copyNanos"));
        long sinkJniNanos = Long.parseLong(sink.getProperty("jniNanos"));

        require(sourceRows == expectedRows, "source rows " + sourceRows + " != expected " + expectedRows);
        require(sinkRows == expectedRows, "sink rows " + sinkRows + " != expected " + expectedRows);
        require(sourceRows == sinkRows, "source/sink row counts differ");
        require(sourcePages == sinkPages, "source/sink page counts differ");
        require(sourceBytes == sinkBytes, "source/sink payload bytes differ");
        if (validation) {
            require(javaSource == rustSource, "Java/Rust source checksums differ");
            require(javaSource == javaSink, "source/sink Java checksums differ");
            require(javaSink == rustSink, "Java/Rust sink checksums differ");
        }
        return new Result(
                sourceRows,
                sourcePages,
                sourceBytes,
                javaSource,
                rustSource,
                javaSink,
                rustSink,
                sourceFillNanos,
                sourceCollectNanos,
                sinkCopyNanos,
                sinkJniNanos,
                execution.getNetRuntime());
    }

    private static long accumulator(JobExecutionResult result, String name) {
        Long value = result.getAccumulatorResult(name);
        if (value == null) {
            throw new IllegalStateException("missing Flink accumulator " + name);
        }
        return value;
    }

    private static Properties readStats(String output) throws IOException {
        Properties properties = new Properties();
        try (InputStream input = Files.newInputStream(Path.of(output + ".stats"))) {
            properties.load(input);
        }
        return properties;
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> options = parseArgs(args);
        String input = required(options, "--input");
        String output = required(options, "--output");
        long rows = Long.parseLong(required(options, "--expected-rows"));
        boolean lean = options.containsKey("--lean");
        boolean validation = !lean;
        boolean objectReuse = Boolean.parseBoolean(options.getOrDefault("--object-reuse", "false"));
        Result result = run(input, output, rows, validation, objectReuse);
        System.out.printf(
                "OK rows=%d pages=%d payloadBytes=%d runtimeMillis=%d validation=%s objectReuse=%s%n",
                result.rows(), result.pages(), result.payloadBytes(), result.runtimeMillis(), validation, objectReuse);
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> options = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            if ("--lean".equals(args[i]) || "--validation".equals(args[i])) {
                options.put(args[i], "true");
            } else if (args[i].startsWith("--") && i + 1 < args.length) {
                options.put(args[i], args[++i]);
            } else {
                throw new IllegalArgumentException("invalid argument: " + args[i]);
            }
        }
        if (options.containsKey("--lean") && options.containsKey("--validation")) {
            throw new IllegalArgumentException("choose either --lean or --validation");
        }
        return options;
    }

    private static String required(Map<String, String> options, String name) {
        String value = options.get(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("missing " + name);
        }
        return value;
    }
}
