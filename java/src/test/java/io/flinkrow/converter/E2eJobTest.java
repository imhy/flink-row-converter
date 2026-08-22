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

import java.nio.file.Path;
import java.util.List;
import org.apache.flink.runtime.jobgraph.DistributionPattern;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class E2eJobTest {
    @TempDir Path temp;

    @Test
    void jobGraphHasSeparateSingleParallelismVerticesAndNetworkEdge() {
        String schema = FixtureGenerator.requiredLineitemSchema();
        JobGraph graph =
                E2eJob.jobGraph("input.parquet", "output.parquet", schema, true, false);
        List<JobVertex> vertices = graph.getVerticesSortedTopologicallyFromSources();
        assertEquals(2, vertices.size());
        assertEquals(1, vertices.get(0).getParallelism());
        assertEquals(1, vertices.get(1).getParallelism());
        assertTrue(vertices.get(0).getName().contains("native-lineitem-source"));
        assertTrue(vertices.get(1).getName().contains("native-lineitem-sink"));
        assertEquals(1, vertices.get(1).getInputs().size());
        assertEquals(
                DistributionPattern.ALL_TO_ALL,
                vertices.get(1).getInputs().get(0).getDistributionPattern());
        StreamConfig sourceConfig = new StreamConfig(vertices.get(0).getConfiguration());
        Object networkSerializer =
                sourceConfig.getTypeSerializerOut(getClass().getClassLoader());
        assertTrue(networkSerializer instanceof RowDataSerializer);
    }

    @Test
    void miniClusterOwnsPagesForWholeJobWithObjectReuseOffAndOn() throws Exception {
        Path input = temp.resolve("input.parquet");
        NativeTestData.createInput(input);
        for (boolean objectReuse : new boolean[] {false, true}) {
            Path output = temp.resolve("output-" + objectReuse + ".parquet");
            E2eJob.Result result = E2eJob.run(input.toString(), output.toString(), 3, true, objectReuse);
            assertEquals(3, result.rows());
            assertEquals(result.javaSourceChecksum(), result.rustSourceChecksum());
            assertEquals(result.javaSourceChecksum(), result.javaSinkChecksum());
            assertEquals(result.javaSinkChecksum(), result.rustSinkChecksum());
        }
    }

    @Test
    void boundedReadAheadPreservesExactResultsAndFreesBothPages() throws Exception {
        Path input = temp.resolve("read-ahead-input.parquet");
        Path output = temp.resolve("read-ahead-output.parquet");
        NativeTestData.createInput(input);
        long allocationsBefore = LifecycleTracker.PAGE_ALLOCATIONS.get();
        long freesBefore = LifecycleTracker.PAGE_FREES.get();
        PipelineOptions options =
                new PipelineOptions(1024, 1024, 1 << 20, 1_048_576, 0, "default", "scalar", true);
        E2eJob.Result result =
                E2eJob.run(input.toString(), output.toString(), 3, true, true, options);
        assertEquals(3, result.rows());
        assertEquals(result.javaSourceChecksum(), result.rustSourceChecksum());
        assertEquals(result.javaSinkChecksum(), result.rustSinkChecksum());
        assertEquals(3, LifecycleTracker.PAGE_ALLOCATIONS.get() - allocationsBefore);
        assertEquals(3, LifecycleTracker.PAGE_FREES.get() - freesBefore);
    }

    @Test
    void adaptiveDictionaryPolicyPreservesExactResultsAcrossJni() throws Exception {
        Path input = temp.resolve("adaptive-input.parquet");
        Path output = temp.resolve("adaptive-output.parquet");
        NativeTestData.createInput(input);
        PipelineOptions options =
                new PipelineOptions(
                        1024, 1024, 1 << 20, 1_048_576, 0, "adaptive", "scalar", false);
        E2eJob.Result result =
                E2eJob.run(input.toString(), output.toString(), 3, true, true, options);
        assertEquals(3, result.rows());
        assertEquals(result.javaSourceChecksum(), result.rustSourceChecksum());
        assertEquals(result.javaSourceChecksum(), result.javaSinkChecksum());
        assertEquals(result.javaSinkChecksum(), result.rustSinkChecksum());
    }
}
