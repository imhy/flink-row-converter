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

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NativeRowCodecTest {
    @TempDir Path temp;

    @Test
    void nativeBoundaryRejectsBadAddressKindsHeadersAndDoubleClose() {
        Path input = temp.resolve("input.parquet");
        NativeTestData.createInput(input);
        assertThrows(
                RuntimeException.class,
                () -> NativeRowCodec.openReaderConfigured(input.toString(), false, 0, "scalar"));
        assertThrows(
                RuntimeException.class,
                () ->
                        NativeRowCodec.openWriterConfigured(
                                temp.resolve("bad-options.parquet").toString(),
                                FixtureGenerator.requiredLineitemSchema(),
                                false,
                                1024,
                                1_048_576,
                                0,
                                "invalid",
                                "scalar"));
        long reader = NativeRowCodec.openReader(input.toString(), true);
        assertThrows(
                RuntimeException.class,
                () -> NativeRowCodec.fillRowPage(reader, 0, RowPage.DEFAULT_CAPACITY));
        try (RowPage tiny = new RowPage(PageFormat.PAGE_HEADER_BYTES)) {
            assertTrue(
                    NativeRowCodec.fillRowPage(reader, tiny.address(), tiny.capacity())
                            < -PageFormat.PAGE_HEADER_BYTES);
            assertThrows(
                    RuntimeException.class,
                    () ->
                            NativeRowCodec.fillRowPage(
                                    reader, tiny.address(), PageFormat.PAGE_HEADER_BYTES - 1));
        }

        long writer =
                NativeRowCodec.openWriter(
                        temp.resolve("output.parquet").toString(),
                        FixtureGenerator.requiredLineitemSchema(),
                        true);
        try (RowPage page = new RowPage()) {
            assertThrows(
                    RuntimeException.class,
                    () -> NativeRowCodec.fillRowPage(writer, page.address(), page.capacity()));
            page.segment().putIntLittleEndian(0, 0);
            assertThrows(
                    RuntimeException.class,
                    () ->
                            NativeRowCodec.writeRowPage(
                                    writer, page.address(), page.capacity(), 40, 1));
        }
        NativeRowCodec.closeWriter(writer);

        byte[] fixture = FixtureGenerator.requiredLineitemPage();
        ByteBuffer header = ByteBuffer.wrap(fixture).order(ByteOrder.LITTLE_ENDIAN);
        int rows = header.getInt(12);
        int used = header.getInt(16);
        long poisonedWriter =
                NativeRowCodec.openWriter(
                        temp.resolve("poisoned.parquet").toString(),
                        FixtureGenerator.requiredLineitemSchema(),
                        true);
        try (RowPage page = new RowPage()) {
            page.segment().put(0, fixture);
            PageFormat.writeHeader(
                    page.segment(),
                    page.capacity(),
                    rows,
                    used,
                    SchemaDescriptor.parse(FixtureGenerator.requiredLineitemSchema()).fingerprint());
            page.segment().put(
                    PageFormat.PAGE_HEADER_BYTES + PageFormat.ROW_HEADER_BYTES + 1,
                    (byte) 1); // required field 0 physical null bit
            assertThrows(
                    RuntimeException.class,
                    () ->
                            NativeRowCodec.writeRowPage(
                                    poisonedWriter,
                                    page.address(),
                                    page.capacity(),
                                    used,
                                    rows));
        }
        assertThrows(RuntimeException.class, () -> NativeRowCodec.closeWriter(poisonedWriter));
        NativeRowCodec.closeReader(reader);
        assertThrows(RuntimeException.class, () -> NativeRowCodec.closeReader(reader));
    }
}
