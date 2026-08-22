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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

class LineitemE2eITCase {
    @org.junit.jupiter.api.io.TempDir Path temp;

    @Test
    void sf1RoundTripHasExactCountChecksumsAndLogicalRows() throws Exception {
        String configured = System.getProperty("flink.row.e2e.input");
        if (configured == null || configured.isBlank()) {
            throw new IllegalStateException(
                    "-Pe2e requires -Dflink.row.e2e.input=/absolute/path/lineitem.parquet");
        }
        Path input = Path.of(configured).toAbsolutePath();
        assertTrue(Files.isRegularFile(input), "SF1 input is missing: " + input);
        E2eBench.validateInput(input, 6_001_215L);
        Path output = temp.resolve("lineitem-sf1-output.parquet");
        LifecycleTracker.Snapshot before = LifecycleTracker.snapshot();
        E2eJob.Result result = E2eJob.run(input.toString(), output.toString(), 6_001_215L, true, false);
        LifecycleTracker.Snapshot after = LifecycleTracker.snapshot();
        assertEquals(6_001_215L, result.rows());
        assertEquals(result.javaSourceChecksum(), result.rustSourceChecksum());
        assertEquals(result.javaSourceChecksum(), result.javaSinkChecksum());
        assertEquals(result.javaSinkChecksum(), result.rustSinkChecksum());
        assertEquals(2, after.pageAllocations() - before.pageAllocations());
        assertEquals(2, after.pageFrees() - before.pageFrees());
        assertEquals(1, after.readerOpens() - before.readerOpens());
        assertEquals(1, after.readerCloses() - before.readerCloses());
        assertEquals(1, after.writerOpens() - before.writerOpens());
        assertEquals(1, after.writerCloses() - before.writerCloses());
        E2eBench.runComparator(input, output);
    }
}
