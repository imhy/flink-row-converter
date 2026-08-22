package io.flinkrow.converter;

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

    private volatile boolean running = true;
    private transient long reader;
    private transient RowPage page;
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
        this.parquetPath = parquetPath;
        this.schemaDescriptor = SchemaDescriptor.parse(schemaDescriptor).canonical();
        this.validation = validation;
    }

    @Override
    public void open(OpenContext context) {
        SchemaDescriptor schema = SchemaDescriptor.parse(schemaDescriptor);
        try {
            page = new RowPage();
            reusableRow = new BinaryRowData(schema.rowType().getFieldCount());
            reader = NativeRowCodec.openReader(parquetPath, validation);
            LifecycleTracker.READER_OPENS.incrementAndGet();
            String nativeSchema = NativeRowCodec.readerSchemaDescriptor(reader);
            if (!schemaDescriptor.equals(nativeSchema)) {
                throw new IllegalArgumentException("reader schema changed after job construction");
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
            if (page != null) {
                page.close();
                page = null;
            }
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
        while (running) {
            long start = System.nanoTime();
            long status = NativeRowCodec.fillRowPage(reader, page.address(), page.capacity());
            fillNanos.add(System.nanoTime() - start);
            if (status == 0) {
                publishResults();
                return;
            }
            if (status < 0) {
                throw new IllegalStateException(
                        "lineitem row requires " + (-status) + " bytes, exceeding fixed page capacity " + page.capacity());
            }
            int used = Math.toIntExact(status);
            int rowCount = PageFormat.rowCount(page.segment());
            if (used != PageFormat.usedBytes(page.segment()) || rowCount <= 0) {
                throw new IllegalStateException("native source returned an inconsistent page");
            }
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
            payloadBytes.add(payloadBytes(page.segment(), used, rowCount));
        }
    }

    private static long payloadBytes(org.apache.flink.core.memory.MemorySegment page, int used, int rows) {
        int cursor = PageFormat.PAGE_HEADER_BYTES;
        long bytes = 0;
        for (int i = 0; i < rows; i++) {
            int length = page.getIntLittleEndian(cursor);
            bytes += length;
            cursor += PageFormat.ROW_HEADER_BYTES + PageFormat.align8(length);
        }
        if (cursor != used) {
            throw new IllegalStateException("source page ends at " + cursor + ", expected " + used);
        }
        return bytes;
    }

    private void publishResults() {
        if (resultsPublished) {
            return;
        }
        if (validation) {
            javaChecksumResult.add(javaChecksum);
            rustChecksumResult.add(NativeRowCodec.readerChecksum(reader));
        }
        resultsPublished = true;
    }

    @Override
    public void cancel() {
        running = false;
    }

    @Override
    public void close() throws Exception {
        RuntimeException failure = null;
        if (reader != 0) {
            try {
                NativeRowCodec.closeReader(reader);
            } catch (RuntimeException e) {
                failure = e;
            } finally {
                reader = 0;
                LifecycleTracker.READER_CLOSES.incrementAndGet();
            }
        }
        if (page != null) {
            page.close();
            page = null;
        }
        super.close();
        if (failure != null) {
            throw failure;
        }
    }
}
