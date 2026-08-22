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
