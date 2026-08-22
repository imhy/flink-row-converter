package io.flinkrow.converter;

import java.util.concurrent.atomic.AtomicLong;

/** Process-local lifecycle counters used by MiniCluster ownership tests. */
final class LifecycleTracker {
    static final AtomicLong PAGE_ALLOCATIONS = new AtomicLong();
    static final AtomicLong PAGE_FREES = new AtomicLong();
    static final AtomicLong READER_OPENS = new AtomicLong();
    static final AtomicLong READER_CLOSES = new AtomicLong();
    static final AtomicLong WRITER_OPENS = new AtomicLong();
    static final AtomicLong WRITER_CLOSES = new AtomicLong();

    private LifecycleTracker() {}

    record Snapshot(
            long pageAllocations,
            long pageFrees,
            long readerOpens,
            long readerCloses,
            long writerOpens,
            long writerCloses) {}

    static Snapshot snapshot() {
        return new Snapshot(
                PAGE_ALLOCATIONS.get(),
                PAGE_FREES.get(),
                READER_OPENS.get(),
                READER_CLOSES.get(),
                WRITER_OPENS.get(),
                WRITER_CLOSES.get());
    }
}
