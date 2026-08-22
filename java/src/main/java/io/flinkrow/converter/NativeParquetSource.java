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

import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.accumulators.LongCounter;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.source.legacy.RichSourceFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryRowData;

/** Non-parallel native Parquet source. */
@SuppressWarnings("deprecation")
public final class NativeParquetSource extends RichSourceFunction<RowData> {
    private static final long serialVersionUID = 1L;

    public static final String ROWS = "native-source.rows";
    public static final String PAGES = "native-source.pages";
    public static final String PAYLOAD_BYTES = "native-source.payload-bytes";
    public static final String FILL_NANOS = "native-source.fill-nanos";
    public static final String COLLECT_NANOS = "native-source.collect-nanos";
    public static final String JAVA_CHECKSUM = "native-source.java-checksum";
    public static final String RUST_CHECKSUM = "native-source.rust-checksum";

    private final String parquetPath;
    private final String schemaDescriptor;
    private final boolean validation;
    private final int pageBytes;
    private final int readerBatchRows;
    private final String kernelMode;
    private final boolean readAhead;

    private volatile boolean running = true;
    private transient long reader;
    private transient RowPage[] rowPages;
    private transient ExecutorService fillExecutor;
    private transient Future<FillResult> pendingFill;
    private transient BinaryRowData reusableRow;
    private transient LongCounter rows;
    private transient LongCounter pages;
    private transient LongCounter payloadBytes;
    private transient LongCounter fillNanos;
    private transient LongCounter collectNanos;
    private transient LongCounter javaChecksumResult;
    private transient LongCounter rustChecksumResult;
    private transient long javaChecksum;
    private transient boolean resultsPublished;

    public NativeParquetSource(String parquetPath, String schemaDescriptor, boolean validation) {
        this(parquetPath, schemaDescriptor, validation, PipelineOptions.DEFAULT);
    }

    public NativeParquetSource(
            String parquetPath, String schemaDescriptor, boolean validation, PipelineOptions options) {
        this.parquetPath = parquetPath;
        this.schemaDescriptor = SchemaDescriptor.parse(schemaDescriptor).canonical();
        this.validation = validation;
        this.pageBytes = options.pageBytes();
        this.readerBatchRows = options.readerBatchRows();
        this.kernelMode = options.kernelMode();
        this.readAhead = options.readAhead();
    }

    @Override
    public void open(OpenContext context) {
        SchemaDescriptor schema = SchemaDescriptor.parse(schemaDescriptor);
        try {
            rowPages = new RowPage[readAhead ? 2 : 1];
            for (int i = 0; i < rowPages.length; i++) {
                rowPages[i] = new RowPage(pageBytes);
            }
            reusableRow = new BinaryRowData(schema.rowType().getFieldCount());
            reader =
                    NativeRowCodec.openReaderConfigured(
                            parquetPath, validation, readerBatchRows, kernelMode);
            LifecycleTracker.READER_OPENS.incrementAndGet();
            String nativeSchema = NativeRowCodec.readerSchemaDescriptor(reader);
            if (!schemaDescriptor.equals(nativeSchema)) {
                throw new IllegalArgumentException("reader schema changed after job construction");
            }
            if (readAhead) {
                fillExecutor =
                        Executors.newSingleThreadExecutor(
                                task -> {
                                    Thread thread = new Thread(task, "flink-row-native-read-ahead");
                                    thread.setDaemon(true);
                                    return thread;
                                });
            }
        } catch (RuntimeException failure) {
            if (reader != 0) {
                try {
                    NativeRowCodec.closeReader(reader);
                } catch (RuntimeException closeFailure) {
                    failure.addSuppressed(closeFailure);
                } finally {
                    LifecycleTracker.READER_CLOSES.incrementAndGet();
                }
                reader = 0;
            }
            closePages();
            throw failure;
        }
        rows = getRuntimeContext().getLongCounter(ROWS);
        pages = getRuntimeContext().getLongCounter(PAGES);
        payloadBytes = getRuntimeContext().getLongCounter(PAYLOAD_BYTES);
        fillNanos = getRuntimeContext().getLongCounter(FILL_NANOS);
        collectNanos = getRuntimeContext().getLongCounter(COLLECT_NANOS);
        javaChecksumResult = getRuntimeContext().getLongCounter(JAVA_CHECKSUM);
        rustChecksumResult = getRuntimeContext().getLongCounter(RUST_CHECKSUM);
        javaChecksum = PageFormat.FNV_OFFSET;
    }

    @Override
    public void run(SourceContext<RowData> context) throws Exception {
        if (readAhead) {
            runReadAhead(context);
        } else {
            runSynchronous(context);
        }
    }

    private void runSynchronous(SourceContext<RowData> context) throws Exception {
        RowPage page = rowPages[0];
        while (running) {
            FillResult result = fill(page);
            fillNanos.add(result.nanos());
            if (result.status() == 0) {
                publishResults();
                return;
            }
            processPage(context, page, validatePageStatus(page, result.status()));
        }
    }

    private void runReadAhead(SourceContext<RowData> context) throws Exception {
        int current = 0;
        RowPage firstPage = rowPages[current];
        pendingFill = fillExecutor.submit(() -> fill(firstPage));
        while (running) {
            FillResult result = awaitPendingFill();
            pendingFill = null;
            fillNanos.add(result.nanos());
            if (!running) {
                return;
            }
            if (result.status() == 0) {
                publishResults();
                return;
            }
            int used = validatePageStatus(rowPages[current], result.status());
            int next = 1 - current;
            RowPage nextPage = rowPages[next];
            pendingFill = fillExecutor.submit(() -> fill(nextPage));
            processPage(context, rowPages[current], used);
            current = next;
        }
    }

    private FillResult fill(RowPage page) {
        long started = System.nanoTime();
        long status = NativeRowCodec.fillRowPage(reader, page.address(), page.capacity());
        return new FillResult(status, System.nanoTime() - started);
    }

    private FillResult awaitPendingFill() throws Exception {
        try {
            return pendingFill.get();
        } catch (CancellationException cancelled) {
            if (!running) {
                return new FillResult(0, 0);
            }
            throw cancelled;
        } catch (ExecutionException failure) {
            Throwable cause = failure.getCause();
            if (cause instanceof Exception exception) {
                throw exception;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new RuntimeException(cause);
        }
    }

    private void processPage(SourceContext<RowData> context, RowPage page, int used)
            throws Exception {
        int rowCount = PageFormat.rowCount(page.segment());
        if (validation) {
            javaChecksum = PageFormat.checksumPayloads(page.segment(), used, rowCount, javaChecksum);
        }
        int cursor = PageFormat.PAGE_HEADER_BYTES;
        long collectStart = System.nanoTime();
        synchronized (context.getCheckpointLock()) {
            for (int i = 0; i < rowCount; i++) {
                int length = page.segment().getIntLittleEndian(cursor);
                reusableRow.pointTo(page.segment(), cursor + PageFormat.ROW_HEADER_BYTES, length);
                context.collect(reusableRow);
                cursor += PageFormat.ROW_HEADER_BYTES + PageFormat.align8(length);
            }
        }
        collectNanos.add(System.nanoTime() - collectStart);
        rows.add(rowCount);
        pages.add(1);
    }

    private static int validatePageStatus(RowPage page, long status) {
        if (status < 0) {
            throw new IllegalStateException(
                    "row requires " + (-status) + " bytes, exceeding page capacity " + page.capacity());
        }
        int used = Math.toIntExact(status);
        int rowCount = PageFormat.rowCount(page.segment());
        if (used != PageFormat.usedBytes(page.segment()) || rowCount <= 0) {
            throw new IllegalStateException("native source returned an inconsistent page");
        }
        return used;
    }

    private void publishResults() {
        if (resultsPublished) {
            return;
        }
        payloadBytes.add(NativeRowCodec.readerPayloadBytes(reader));
        if (validation) {
            javaChecksumResult.add(javaChecksum);
            rustChecksumResult.add(NativeRowCodec.readerChecksum(reader));
        }
        resultsPublished = true;
    }

    @Override
    public void cancel() {
        running = false;
        Future<FillResult> fill = pendingFill;
        if (fill != null) {
            fill.cancel(true);
        }
        ExecutorService executor = fillExecutor;
        if (executor != null) {
            executor.shutdownNow();
        }
    }

    @Override
    public void close() throws Exception {
        RuntimeException failure = null;
        boolean workerStopped = stopFillWorker();
        if (!workerStopped) {
            failure = new IllegalStateException("native read-ahead worker did not stop within 30 seconds");
        }
        if (workerStopped && reader != 0) {
            try {
                NativeRowCodec.closeReader(reader);
            } catch (RuntimeException e) {
                failure = e;
            } finally {
                reader = 0;
                LifecycleTracker.READER_CLOSES.incrementAndGet();
            }
        }
        if (workerStopped) {
            closePages();
        }
        super.close();
        if (failure != null) {
            throw failure;
        }
    }

    private boolean stopFillWorker() {
        ExecutorService executor = fillExecutor;
        fillExecutor = null;
        pendingFill = null;
        if (executor == null) {
            return true;
        }
        executor.shutdownNow();
        try {
            return executor.awaitTermination(30, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private void closePages() {
        if (rowPages == null) {
            return;
        }
        for (RowPage page : rowPages) {
            if (page != null) {
                page.close();
            }
        }
        rowPages = null;
    }

    private record FillResult(long status, long nanos) {}
}
