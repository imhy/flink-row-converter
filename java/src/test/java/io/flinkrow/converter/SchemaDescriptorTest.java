package io.flinkrow.converter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import org.junit.jupiter.api.Test;

class SchemaDescriptorTest {
    @Test
    void requiredLineitemRoundTripsAndMatchesFlinkFingerprint() {
        String text = FixtureGenerator.requiredLineitemSchema();
        SchemaDescriptor descriptor = SchemaDescriptor.parse(text);
        assertEquals(text, descriptor.canonical());
        long fixtureFingerprint =
                ByteBuffer.wrap(FixtureGenerator.requiredLineitemPage())
                        .order(ByteOrder.LITTLE_ENDIAN)
                        .getLong(24);
        assertEquals(fixtureFingerprint, descriptor.fingerprint());
    }

    @Test
    void malformedDuplicateAndExtraFieldsAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> SchemaDescriptor.parse(""));
        assertThrows(
                IllegalArgumentException.class,
                () -> SchemaDescriptor.parse("arity=1\nx,bigint,false\ny,int,false\n"));
        assertThrows(
                IllegalArgumentException.class,
                () -> SchemaDescriptor.parse("arity=2\nx,bigint,false\nx,int,false\n"));
        assertThrows(
                IllegalArgumentException.class,
                () -> SchemaDescriptor.parse("arity=1\nx,decimal(19,2),false\n"));
    }
}
