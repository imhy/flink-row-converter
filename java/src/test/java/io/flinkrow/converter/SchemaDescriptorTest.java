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
