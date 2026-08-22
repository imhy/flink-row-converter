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

    public static long openReader(String parquetPath, boolean validationEnabled) {
        return openReaderConfigured(parquetPath, validationEnabled, 1024, "auto");
    }
    public static native long openReaderConfigured(
            String parquetPath, boolean validationEnabled, int batchRows, String kernelMode);
    public static native String readerSchemaDescriptor(long reader);
    public static native long fillRowPage(long reader, long pageAddress, int pageCapacity);
    public static native long readerPayloadBytes(long reader);
    public static native long readerChecksum(long reader);
    public static native void closeReader(long reader);
    public static long openWriter(String parquetPath, String schemaDescriptor, boolean validationEnabled) {
        return openWriterConfigured(
                parquetPath, schemaDescriptor, validationEnabled, 1024, 1_048_576, 0, "default", "auto");
    }
    public static native long openWriterConfigured(
            String parquetPath,
            String schemaDescriptor,
            boolean validationEnabled,
            int batchRows,
            int maxRowGroupRows,
            long maxRowGroupBytes,
            String dictionaryPolicy,
            String kernelMode);
    public static native void writeRowPage(
            long writer, long pageAddress, int pageCapacity, int usedBytes, int rowCount);
    public static native long closeWriter(long writer);
}
