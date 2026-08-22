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

import java.util.Set;
import java.util.stream.Collectors;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.junit.jupiter.api.Test;

class PureJavaFlinkJobTest {
    @Test
    void pureJavaTopologyHasOneNativeFlinkReaderAndWriter() {
        JobGraph graph = PureJavaFlinkJob.jobGraph("input.parquet", "output-directory");
        Set<String> names =
                graph.getVerticesSortedTopologicallyFromSources().stream()
                        .map(vertex -> vertex.getName())
                        .collect(Collectors.toSet());
        assertEquals(2, names.size());
        assertTrue(names.stream().anyMatch(name -> name.contains("pure-java-parquet-source")));
        assertTrue(names.stream().anyMatch(name -> name.contains("pure-java-parquet-sink")));
    }

    @Test
    void lineitemSchemaMatchesTheMvpSchema() {
        SchemaDescriptor schema = SchemaDescriptor.parse(PureJavaFlinkJob.LINEITEM_DESCRIPTOR);
        assertEquals(16, schema.rowType().getFieldCount());
        assertEquals("l_orderkey", schema.rowType().getFieldNames().get(0));
        assertEquals("l_comment", schema.rowType().getFieldNames().get(15));
        assertTrue(schema.rowType().getChildren().stream().noneMatch(type -> type.isNullable()));
    }
}
