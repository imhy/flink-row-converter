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
