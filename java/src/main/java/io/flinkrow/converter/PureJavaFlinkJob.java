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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;
import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.formats.parquet.ParquetColumnarRowInputFormat;
import org.apache.flink.formats.parquet.row.ParquetRowDataBuilder;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.OutputFileConfig;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.BasePathBucketAssigner;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;

/** Pure Flink/Java Parquet lineitem round trip used as the benchmark baseline. */
public final class PureJavaFlinkJob {
    static final int READER_BATCH_ROWS = 1024;
    static final int WRITER_ROW_GROUP_BYTES = 128 * 1024 * 1024;
    static final String LINEITEM_DESCRIPTOR =
            """
            arity=16
            l_orderkey,bigint,false
            l_partkey,bigint,false
            l_suppkey,bigint,false
            l_linenumber,int,false
            l_quantity,decimal(15,2),false
            l_extendedprice,decimal(15,2),false
            l_discount,decimal(15,2),false
            l_tax,decimal(15,2),false
            l_returnflag,string,false
            l_linestatus,string,false
            l_shipdate,date,false
            l_commitdate,date,false
            l_receiptdate,date,false
            l_shipinstruct,string,false
            l_shipmode,string,false
            l_comment,string,false
            """;

    private PureJavaFlinkJob() {}

    public record Result(long runtimeMillis, Path outputFile) {}

    public static StreamExecutionEnvironment topology(String input, String outputDirectory) {
        RowType rowType = SchemaDescriptor.parse(LINEITEM_DESCRIPTOR).rowType();
        InternalTypeInfo<RowData> typeInfo = InternalTypeInfo.of(rowType);
        org.apache.hadoop.conf.Configuration hadoop = new org.apache.hadoop.conf.Configuration();

        ParquetColumnarRowInputFormat<FileSourceSplit> inputFormat =
                new ParquetColumnarRowInputFormat<>(
                        hadoop, rowType, typeInfo, READER_BATCH_ROWS, true, true);
        FileSource<RowData> fileSource =
                FileSource.forBulkFileFormat(
                                inputFormat,
                                new org.apache.flink.core.fs.Path(Path.of(input).toUri()))
                        .build();

        hadoop.set("parquet.compression", "UNCOMPRESSED");
        hadoop.setInt("parquet.block.size", WRITER_ROW_GROUP_BYTES);
        FileSink<RowData> fileSink =
                FileSink.forBulkFormat(
                                new org.apache.flink.core.fs.Path(Path.of(outputDirectory).toUri()),
                                ParquetRowDataBuilder.createWriterFactory(rowType, hadoop, true))
                        .withBucketAssigner(new BasePathBucketAssigner<>())
                        .withOutputFileConfig(
                                OutputFileConfig.builder()
                                        .withPartPrefix("part")
                                        .withPartSuffix(".parquet")
                                        .build())
                        .build();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(2);
        env.setParallelism(2);
        env.getConfig().enableObjectReuse();
        DataStream<RowData> source =
                env.fromSource(
                                fileSource,
                                WatermarkStrategy.noWatermarks(),
                                "pure-java-parquet-source",
                                typeInfo)
                        .name("pure-java-parquet-source")
                        .uid("pure-java-parquet-source")
                        .setParallelism(1);
        source.rebalance()
                .sinkTo(fileSink)
                .name("pure-java-parquet-sink")
                .uid("pure-java-parquet-sink")
                .setParallelism(1);
        return env;
    }

    public static JobGraph jobGraph(String input, String outputDirectory) {
        return topology(input, outputDirectory).getStreamGraph().getJobGraph();
    }

    public static Result run(String input, String outputDirectory) throws Exception {
        Path directory = Path.of(outputDirectory).toAbsolutePath();
        if (Files.exists(directory)) {
            throw new IllegalArgumentException("output directory already exists: " + directory);
        }
        JobExecutionResult execution =
                topology(input, directory.toString()).execute("pure-flink-java-lineitem");
        return new Result(execution.getNetRuntime(), findOutputFile(directory));
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: PureJavaFlinkJob <input.parquet> <output-directory>");
            System.exit(2);
        }
        Result result = run(args[0], args[1]);
        System.out.printf(
                "OK runtimeMillis=%d output=%s%n", result.runtimeMillis(), result.outputFile());
    }

    static Path findOutputFile(Path directory) throws Exception {
        try (Stream<Path> files = Files.walk(directory)) {
            List<Path> parquetFiles =
                    files.filter(Files::isRegularFile)
                            .filter(path -> path.getFileName().toString().endsWith(".parquet"))
                            .sorted(Comparator.comparing(Path::toString))
                            .toList();
            if (parquetFiles.size() != 1) {
                throw new IllegalStateException(
                        "expected exactly one Parquet output in "
                                + directory
                                + ", found "
                                + parquetFiles.size());
            }
            return parquetFiles.get(0).toAbsolutePath();
        }
    }
}
