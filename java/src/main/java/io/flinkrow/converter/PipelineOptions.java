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

import java.io.Serializable;
import java.util.Set;

/** Serializable native pipeline tuning options with portable defaults. */
public record PipelineOptions(
        int readerBatchRows,
        int writerBatchRows,
        int pageBytes,
        int maxRowGroupRows,
        long maxRowGroupBytes,
        String dictionaryPolicy,
        String kernelMode,
        boolean readAhead)
        implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Set<String> DICTIONARY_POLICIES = Set.of("default", "off", "adaptive");
    private static final Set<String> KERNEL_MODES = Set.of("scalar", "auto", "avx2");

    public static final PipelineOptions DEFAULT =
            new PipelineOptions(
                    1024, 1024, 1 * 1024 * 1024, 1_048_576, 0, "default", "auto", false);

    public PipelineOptions {
        if (readerBatchRows <= 0 || writerBatchRows <= 0 || maxRowGroupRows <= 0) {
            throw new IllegalArgumentException("batch and maximum row-group row counts must be positive");
        }
        if (pageBytes < PageFormat.PAGE_HEADER_BYTES || pageBytes > RowPage.MAX_CAPACITY) {
            throw new IllegalArgumentException("invalid row-page capacity: " + pageBytes);
        }
        if (maxRowGroupBytes < 0) {
            throw new IllegalArgumentException("maximum row-group bytes must be non-negative");
        }
        if (!DICTIONARY_POLICIES.contains(dictionaryPolicy)) {
            throw new IllegalArgumentException(
                    "dictionary policy must be default, off, or adaptive: " + dictionaryPolicy);
        }
        if (!KERNEL_MODES.contains(kernelMode)) {
            throw new IllegalArgumentException("kernel mode must be scalar, auto, or avx2: " + kernelMode);
        }
    }
}
