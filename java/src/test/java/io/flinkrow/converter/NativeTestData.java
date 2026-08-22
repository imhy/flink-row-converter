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

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;

final class NativeTestData {
    private NativeTestData() {}

    static void createInput(Path path) {
        byte[] fixture = FixtureGenerator.requiredLineitemPage();
        ByteBuffer header = ByteBuffer.wrap(fixture).order(ByteOrder.LITTLE_ENDIAN);
        int rows = header.getInt(12);
        int used = header.getInt(16);
        String descriptor = FixtureGenerator.requiredLineitemSchema();
        try (RowPage page = new RowPage()) {
            page.segment().put(0, fixture);
            PageFormat.writeHeader(
                    page.segment(),
                    page.capacity(),
                    rows,
                    used,
                    SchemaDescriptor.parse(descriptor).fingerprint());
            long writer = NativeRowCodec.openWriter(path.toString(), descriptor, true);
            boolean open = true;
            try {
                NativeRowCodec.writeRowPage(writer, page.address(), page.capacity(), used, rows);
                NativeRowCodec.closeWriter(writer);
                open = false;
            } finally {
                if (open) {
                    try {
                        NativeRowCodec.closeWriter(writer);
                    } catch (RuntimeException ignored) {
                        // Preserve the primary fixture construction failure.
                    }
                }
            }
        }
    }
}
