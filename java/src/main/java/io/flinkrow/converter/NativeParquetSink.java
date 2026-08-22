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
import java.io.Serializable;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Properties;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.metrics.Counter;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.binary.BinarySection;
import org.apache.flink.table.data.binary.NestedRowData;
import org.apache.flink.types.RowKind;

/** Single-writer Sink v2 adapter that batches binary rows into native pages. */
public final class NativeParquetSink implements Sink<RowData>, Serializable {
    private static final long serialVersionUID = 1L;

    private final String parquetPath;
    private final String schemaDescriptor;
    private final boolean validation;
    private final PipelineOptions options;

    public NativeParquetSink(String parquetPath, String schemaDescriptor, boolean validation) {
        this(parquetPath, schemaDescriptor, validation, PipelineOptions.DEFAULT);
    }

    public NativeParquetSink(
            String parquetPath, String schemaDescriptor, boolean validation, PipelineOptions options) {
        this.parquetPath = parquetPath;
        this.schemaDescriptor = SchemaDescriptor.parse(schemaDescriptor).canonical();
        this.validation = validation;
        this.options = options;
    }

    @Override
    public SinkWriter<RowData> createWriter(WriterInitContext context) throws IOException {
        try {
            return new Writer(parquetPath, schemaDescriptor, validation, options, context);
        } catch (RuntimeException e) {
            throw new IOException("failed to create native Parquet writer", e);
        }
    }

    static final class Writer implements SinkWriter<RowData> {
        private final String parquetPath;
        private final boolean validation;
        private final long fingerprint;
        private final RowPage page;
        private final Counter rowsMetric;
        private final Counter pagesMetric;
        private final Counter bytesMetric;
        private final Counter copyNanosMetric;
        private final Counter jniNanosMetric;

        private long writer;
        private int cursor = PageFormat.PAGE_HEADER_BYTES;
        private int rowCount;
        private long rows;
        private long pages;
        private long payloadBytes;
        private long pagePayloadBytes;
        private long copyNanos;
        private long jniNanos;
        private long javaChecksum = PageFormat.FNV_OFFSET;
        private boolean closed;

        Writer(
                String parquetPath,
                String descriptor,
                boolean validation,
                PipelineOptions options,
                WriterInitContext context) {
            this.parquetPath = parquetPath;
            this.validation = validation;
            this.fingerprint = SchemaDescriptor.parse(descriptor).fingerprint();
            this.writer =
                    NativeRowCodec.openWriterConfigured(
                            parquetPath,
                            descriptor,
                            validation,
                            options.writerBatchRows(),
                            options.maxRowGroupRows(),
                            options.maxRowGroupBytes(),
                            options.dictionaryPolicy(),
                            options.kernelMode());
            LifecycleTracker.WRITER_OPENS.incrementAndGet();
            try {
                this.page = new RowPage(options.pageBytes());
            } catch (RuntimeException failure) {
                try {
                    NativeRowCodec.closeWriter(writer);
                } catch (RuntimeException closeFailure) {
                    failure.addSuppressed(closeFailure);
                } finally {
                    LifecycleTracker.WRITER_CLOSES.incrementAndGet();
                }
                writer = 0;
                throw failure;
            }
            this.rowsMetric = context.metricGroup().counter("rows");
            this.pagesMetric = context.metricGroup().counter("pages");
            this.bytesMetric = context.metricGroup().counter("payloadBytes");
            this.copyNanosMetric = context.metricGroup().counter("copyNanos");
            this.jniNanosMetric = context.metricGroup().counter("jniNanos");
        }

        @Override
        public void write(RowData element, Context context) throws IOException {
            if (closed) {
                throw new IOException("sink writer is closed");
            }
            if (element.getRowKind() != RowKind.INSERT) {
                throw new IOException("only RowKind.INSERT is supported, got " + element.getRowKind());
            }
            if (!(element instanceof BinaryRowData) && !(element instanceof NestedRowData)) {
                throw new IOException(
                        "only BinaryRowData and NestedRowData are supported, got " + element.getClass().getName());
            }
            BinarySection row = (BinarySection) element;
            int size = row.getSizeInBytes();
            int recordSize = PageFormat.ROW_HEADER_BYTES + PageFormat.align8(size);
            if (cursor + recordSize > page.capacity()) {
                flushPage();
            }
            if (cursor + recordSize > page.capacity()) {
                throw new IOException(
                        "lineitem row requires " + (PageFormat.PAGE_HEADER_BYTES + recordSize)
                                + " bytes, exceeding fixed page capacity " + page.capacity());
            }

            long started = System.nanoTime();
            page.segment().putIntLittleEndian(cursor, size);
            page.segment().putIntLittleEndian(cursor + 4, 0);
            copySection(row, page.segment(), cursor + PageFormat.ROW_HEADER_BYTES);
            int paddedEnd = cursor + recordSize;
            for (int i = cursor + PageFormat.ROW_HEADER_BYTES + size; i < paddedEnd; i++) {
                page.segment().put(i, (byte) 0);
            }
            copyNanos += System.nanoTime() - started;
            cursor = paddedEnd;
            rowCount++;
            pagePayloadBytes += size;
        }

        private static void copySection(BinarySection source, MemorySegment target, int targetOffset)
                throws IOException {
            int sourceOffset = source.getOffset();
            int remaining = source.getSizeInBytes();
            for (MemorySegment segment : source.getSegments()) {
                if (sourceOffset >= segment.size()) {
                    sourceOffset -= segment.size();
                    continue;
                }
                int copied = Math.min(remaining, segment.size() - sourceOffset);
                segment.copyTo(sourceOffset, target, targetOffset, copied);
                targetOffset += copied;
                remaining -= copied;
                sourceOffset = 0;
                if (remaining == 0) {
                    return;
                }
            }
            throw new IOException("binary row segments contain fewer bytes than the declared row size");
        }

        @Override
        public void flush(boolean endOfInput) throws IOException {
            flushPage();
        }

        private void flushPage() throws IOException {
            if (rowCount == 0) {
                return;
            }
            PageFormat.writeHeader(page.segment(), page.capacity(), rowCount, cursor, fingerprint);
            long candidateChecksum = javaChecksum;
            if (validation) {
                candidateChecksum =
                        PageFormat.checksumPayloads(page.segment(), cursor, rowCount, javaChecksum);
            }
            long started = System.nanoTime();
            try {
                NativeRowCodec.writeRowPage(writer, page.address(), page.capacity(), cursor, rowCount);
            } catch (RuntimeException e) {
                throw new IOException("native page write failed", e);
            } finally {
                jniNanos += System.nanoTime() - started;
            }
            javaChecksum = candidateChecksum;
            rows += rowCount;
            pages++;
            payloadBytes += pagePayloadBytes;
            rowsMetric.inc(rowCount);
            pagesMetric.inc();
            bytesMetric.inc(pagePayloadBytes);
            copyNanosMetric.inc(copyNanos - copyNanosMetric.getCount());
            jniNanosMetric.inc(jniNanos - jniNanosMetric.getCount());
            cursor = PageFormat.PAGE_HEADER_BYTES;
            rowCount = 0;
            pagePayloadBytes = 0;
        }

        @Override
        public void close() throws Exception {
            if (closed) {
                return;
            }
            closed = true;
            Exception failure = null;
            long rustChecksum = 0;
            try {
                flushPage();
            } catch (Exception e) {
                failure = e;
            }
            if (writer != 0) {
                try {
                    rustChecksum = NativeRowCodec.closeWriter(writer);
                } catch (Exception e) {
                    if (failure == null) {
                        failure = e;
                    } else {
                        failure.addSuppressed(e);
                    }
                } finally {
                    writer = 0;
                    LifecycleTracker.WRITER_CLOSES.incrementAndGet();
                }
            }
            page.close();
            if (failure == null) {
                writeStats(rustChecksum);
            } else {
                throw failure;
            }
        }

        private void writeStats(long rustChecksum) throws IOException {
            Path output = Path.of(parquetPath).toAbsolutePath();
            Path sidecar = Path.of(parquetPath + ".stats").toAbsolutePath();
            Path parent = sidecar.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            Path temporary = Files.createTempFile(parent, output.getFileName().toString(), ".stats.tmp");
            Properties stats = new Properties();
            stats.setProperty("rows", Long.toString(rows));
            stats.setProperty("pages", Long.toString(pages));
            stats.setProperty("payloadBytes", Long.toString(payloadBytes));
            stats.setProperty("copyNanos", Long.toString(copyNanos));
            stats.setProperty("jniNanos", Long.toString(jniNanos));
            stats.setProperty("validation", Boolean.toString(validation));
            stats.setProperty("javaChecksum", Long.toUnsignedString(validation ? javaChecksum : 0));
            stats.setProperty("rustChecksum", Long.toUnsignedString(rustChecksum));
            try (OutputStream stream = Files.newOutputStream(temporary)) {
                stats.store(stream, "flink-row-converter sink stats");
            }
            try {
                Files.move(
                        temporary,
                        sidecar,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temporary, sidecar, StandardCopyOption.REPLACE_EXISTING);
            }
        }
    }
}
