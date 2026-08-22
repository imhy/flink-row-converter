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
