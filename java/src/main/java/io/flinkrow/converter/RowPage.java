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
