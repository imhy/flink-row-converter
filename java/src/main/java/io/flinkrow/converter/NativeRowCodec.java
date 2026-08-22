package io.flinkrow.converter;

import java.nio.file.Path;

/** Native entry points; the library path is always explicit and absolute. */
public final class NativeRowCodec {
    public static final String JNI_PATH_PROPERTY = "flink.row.jni.path";

    static {
        String configured = System.getProperty(JNI_PATH_PROPERTY);
        if (configured == null || configured.isBlank()) {
            throw new ExceptionInInitializerError("missing -D" + JNI_PATH_PROPERTY + "=/absolute/path/libflink_row_jni.so");
        }
        Path path = Path.of(configured);
        if (!path.isAbsolute()) {
            throw new ExceptionInInitializerError(JNI_PATH_PROPERTY + " must be absolute: " + path);
        }
        System.load(path.normalize().toString());
    }

    private NativeRowCodec() {}

    public static native long openReader(String parquetPath, boolean validationEnabled);
    public static native String readerSchemaDescriptor(long reader);
    public static native long fillRowPage(long reader, long pageAddress, int pageCapacity);
    public static native long readerChecksum(long reader);
    public static native void closeReader(long reader);
    public static native long openWriter(String parquetPath, String schemaDescriptor, boolean validationEnabled);
    public static native void writeRowPage(
            long writer, long pageAddress, int pageCapacity, int usedBytes, int rowCount);
    public static native long closeWriter(long writer);
}
