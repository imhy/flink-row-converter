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
}
