package io.flinkrow.converter;

import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.core.memory.MemorySegmentFactory;

/** One deterministically freed, unpooled, unsafe off-heap page. */
final class RowPage implements AutoCloseable {
    static final int DEFAULT_CAPACITY = 1 * 1024 * 1024;
    static final int MAX_CAPACITY = 16 * 1024 * 1024;

    private MemorySegment segment;
    private final int capacity;

    RowPage() {
        this(DEFAULT_CAPACITY);
    }

    RowPage(int capacity) {
        if (capacity < PageFormat.PAGE_HEADER_BYTES || capacity > MAX_CAPACITY) {
            throw new IllegalArgumentException("invalid row-page capacity: " + capacity);
        }
        this.capacity = capacity;
        this.segment = MemorySegmentFactory.allocateOffHeapUnsafeMemory(capacity);
        LifecycleTracker.PAGE_ALLOCATIONS.incrementAndGet();
    }

    MemorySegment segment() {
        if (segment == null) {
            throw new IllegalStateException("row page is closed");
        }
        return segment;
    }

    long address() {
        return segment().getAddress();
    }

    int capacity() {
        return capacity;
    }

    @Override
    public void close() {
        if (segment != null) {
            segment.free();
            segment = null;
            LifecycleTracker.PAGE_FREES.incrementAndGet();
        }
    }
}
