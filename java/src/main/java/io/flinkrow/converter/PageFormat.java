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

import org.apache.flink.core.memory.MemorySegment;

final class PageFormat {
    static final int PAGE_MAGIC = 0x31505246;
    static final int PAGE_HEADER_BYTES = 40;
    static final int ROW_HEADER_BYTES = 8;
    static final long FNV_OFFSET = 0xcbf29ce484222325L;
    private static final long FNV_PRIME = 0x100000001b3L;

    private PageFormat() {}

    static int align8(int value) {
        return (value + 7) & ~7;
    }

    static int rowCount(MemorySegment page) {
        return page.getIntLittleEndian(12);
    }

    static int usedBytes(MemorySegment page) {
        return page.getIntLittleEndian(16);
    }

    static void writeHeader(MemorySegment page, int capacity, int rows, int used, long fingerprint) {
        page.putIntLittleEndian(0, PAGE_MAGIC);
        page.put(4, (byte) 1);
        page.put(5, (byte) 0);
        page.put(6, (byte) PAGE_HEADER_BYTES);
        page.put(7, (byte) 0);
        page.putIntLittleEndian(8, 0);
        page.putIntLittleEndian(12, rows);
        page.putIntLittleEndian(16, used);
        page.putIntLittleEndian(20, capacity);
        page.putLongLittleEndian(24, fingerprint);
        page.putIntLittleEndian(32, 1);
        page.putIntLittleEndian(36, 0);
    }

    static long checksumPayloads(MemorySegment page, int used, int rows, long initial) {
        int cursor = PAGE_HEADER_BYTES;
        long checksum = initial;
        for (int row = 0; row < rows; row++) {
            int length = page.getIntLittleEndian(cursor);
            int payload = cursor + ROW_HEADER_BYTES;
            if (length < 0 || payload + align8(length) > used) {
                throw new IllegalArgumentException("corrupt row envelope at row " + row);
            }
            for (int i = 0; i < length; i++) {
                checksum ^= page.get(payload + i) & 0xffL;
                checksum *= FNV_PRIME;
            }
            cursor = payload + align8(length);
        }
        if (cursor != used) {
            throw new IllegalArgumentException("row count and used bytes disagree");
        }
        return checksum;
    }
}
