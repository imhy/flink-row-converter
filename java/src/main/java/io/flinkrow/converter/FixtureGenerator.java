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

import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.binary.BinarySegmentUtils;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.BooleanType;
import org.apache.flink.table.types.logical.DateType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.DoubleType;
import org.apache.flink.table.types.logical.FloatType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.SmallIntType;
import org.apache.flink.table.types.logical.TinyIntType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Generates golden row-page fixtures for the Rust differential tests.
 *
 * <p>For each test schema and value corpus, rows are encoded through the normative reference path
 * {@link RowDataSerializer#toBinaryRow(RowData)} and wrapped in the row-page envelope (design doc
 * section 5.1): a 40-byte little-endian header followed by row records (u32 payload size, u32
 * flags = 0, payload, zero padding to 8-byte alignment). Pages are sized exactly (capacity =
 * usedBytes).
 *
 * <p>Every generated page is verified immediately: the envelope is re-parsed, a {@link
 * BinaryRowData} is pointed at each row record, and all fields are read back with Flink getters
 * and compared against the original {@link GenericRowData} values.
 *
 * <p>Usage: {@code FixtureGenerator [outputDir]} to generate (default output:
 * {@code ../crates/flink-row-core/tests/fixtures}), or {@code FixtureGenerator --verify [dir]} to
 * re-verify existing fixture files without writing.
 */
public final class FixtureGenerator {

    // ---- row-page ABI (mirrors crates/flink-row-core/src/page.rs) ----
    private static final int PAGE_MAGIC = 0x31505246; // "FRP1"
    private static final int ABI_MAJOR = 1;
    private static final int PAGE_HEADER_BYTES = 40;
    private static final int ROW_HEADER_BYTES = 8;
    private static final long FLINK_LAYOUT_VERSION = 1;

    // ---- fingerprint type tags (mirrors RowSchema::fingerprint) ----
    private static final int TAG_BOOLEAN = 1;
    private static final int TAG_TINYINT = 2;
    private static final int TAG_SMALLINT = 3;
    private static final int TAG_INT = 4;
    private static final int TAG_BIGINT = 5;
    private static final int TAG_FLOAT = 6;
    private static final int TAG_DOUBLE = 7;
    private static final int TAG_DATE = 8;
    private static final int TAG_STRING = 9;
    private static final int TAG_BINARY = 10;
    private static final int TAG_DECIMAL = 11;

    private static final long FNV_OFFSET = 0xcbf29ce484222325L;
    private static final long FNV_PRIME = 0x100000001b3L;

    /** One schema field: descriptor text + Flink logical type + fingerprint material. */
    private record FieldDef(
            String name,
            String type,
            boolean nullable,
            LogicalType logicalType,
            int tag,
            int precision,
            int scale) {}

    /** A named test case: schema plus the row corpus. */
    private record Case(String name, List<FieldDef> fields, List<GenericRowData> rows) {}

    private FixtureGenerator() {}

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("--verify")) {
            Path dir = args.length > 1 ? Path.of(args[1]) : defaultOutputDir();
            int verified = 0;
            for (Case c : cases()) {
                byte[] page = Files.readAllBytes(dir.resolve(c.name() + ".page"));
                verifyCase(c, page);
                verified++;
            }
            System.out.println("verified " + verified + " fixture pages in " + dir.toAbsolutePath());
            return;
        }
        Path out = args.length > 0 ? Path.of(args[0]) : defaultOutputDir();
        generate(out);
        System.out.println("fixtures written to " + out.toAbsolutePath());
    }

    private static Path defaultOutputDir() {
        return Path.of("..", "crates", "flink-row-core", "tests", "fixtures");
    }

    /** Generate every case into {@code outDir}, verifying each page before writing it. */
    public static void generate(Path outDir) throws Exception {
        Files.createDirectories(outDir);
        for (Case c : cases()) {
            byte[] page = encodePage(c);
            verifyCase(c, page);
            Files.write(outDir.resolve(c.name() + ".schema"), schemaText(c).getBytes(StandardCharsets.UTF_8));
            Files.write(outDir.resolve(c.name() + ".page"), page);
        }
    }

    /** Small, required-nullability lineitem fixture used by self-contained JNI/MiniCluster tests. */
    static byte[] requiredLineitemPage() {
        return encodePage(requiredLineitem());
    }

    static String requiredLineitemSchema() {
        return schemaText(requiredLineitem());
    }

    private static Case requiredLineitem() {
        Case nullable = lineitemLike();
        List<FieldDef> fields =
                nullable.fields().stream()
                        .map(
                                field ->
                                        new FieldDef(
                                                field.name(),
                                                field.type(),
                                                false,
                                                field.logicalType().copy(false),
                                                field.tag(),
                                                field.precision(),
                                                field.scale()))
                        .toList();
        return new Case("lineitem_required", fields, nullable.rows().subList(0, 3));
    }

    // ------------------------------------------------------------------
    // Encoding through the normative reference path
    // ------------------------------------------------------------------

    private static byte[] encodePage(Case c) {
        LogicalType[] types = c.fields().stream().map(FieldDef::logicalType).toArray(LogicalType[]::new);
        RowDataSerializer serializer = new RowDataSerializer(types);
        List<byte[]> payloads = new ArrayList<>(c.rows().size());
        for (GenericRowData row : c.rows()) {
            BinaryRowData binary = serializer.toBinaryRow(row);
            // The serializer reuses its buffer, so copy the payload out immediately.
            payloads.add(
                    BinarySegmentUtils.copyToBytes(
                            binary.getSegments(), binary.getOffset(), binary.getSizeInBytes()));
        }
        return buildPage(fingerprint(c.fields()), payloads);
    }

    private static byte[] buildPage(long fingerprint, List<byte[]> payloads) {
        int used = PAGE_HEADER_BYTES;
        for (byte[] p : payloads) {
            used += ROW_HEADER_BYTES + align8(p.length);
        }
        byte[] page = new byte[used];
        putU32(page, 0, PAGE_MAGIC);
        putU16(page, 4, ABI_MAJOR);
        putU16(page, 6, PAGE_HEADER_BYTES);
        putU32(page, 8, 0); // flags
        putU32(page, 12, payloads.size());
        putU32(page, 16, used);
        putU32(page, 20, used); // capacity == usedBytes: pages are sized exactly
        putU64(page, 24, fingerprint);
        putU32(page, 32, (int) FLINK_LAYOUT_VERSION);
        putU32(page, 36, 0); // reserved
        int cursor = PAGE_HEADER_BYTES;
        for (byte[] p : payloads) {
            putU32(page, cursor, p.length);
            putU32(page, cursor + 4, 0); // row flags
            System.arraycopy(p, 0, page, cursor + ROW_HEADER_BYTES, p.length);
            cursor += ROW_HEADER_BYTES + align8(p.length);
        }
        return page;
    }

    /** FNV-1a over the canonical serialization, byte-for-byte identical to the Rust side. */
    static long fingerprint(List<FieldDef> fields) {
        long hash = FNV_OFFSET;
        for (byte b : "FRC1".getBytes(StandardCharsets.US_ASCII)) {
            hash = fnv(hash, b);
        }
        for (FieldDef f : fields) {
            hash = fnv(hash, (byte) f.tag());
            if (f.tag() == TAG_DECIMAL) {
                hash = fnv(hash, (byte) f.precision());
                hash = fnv(hash, (byte) f.scale());
            }
            hash = fnv(hash, (byte) (f.nullable() ? 1 : 0));
        }
        return hash;
    }

    private static long fnv(long hash, byte b) {
        hash ^= (b & 0xffL);
        hash *= FNV_PRIME;
        return hash;
    }

    private static String schemaText(Case c) {
        StringBuilder sb = new StringBuilder();
        sb.append("arity=").append(c.fields().size()).append('\n');
        for (FieldDef f : c.fields()) {
            sb.append(f.name()).append(',').append(f.type()).append(',').append(f.nullable()).append('\n');
        }
        return sb.toString();
    }

    // ------------------------------------------------------------------
    // Verification: parse the envelope, pointTo each row, compare values
    // ------------------------------------------------------------------

    private static void verifyCase(Case c, byte[] page) {
        check(page.length >= PAGE_HEADER_BYTES, c, "page smaller than header");
        check(getU32(page, 0) == PAGE_MAGIC, c, "bad magic");
        check(getU16(page, 4) == ABI_MAJOR, c, "bad ABI major");
        check(getU16(page, 6) == PAGE_HEADER_BYTES, c, "bad header size");
        check(getU32(page, 8) == 0, c, "flags not zero");
        check(getU32(page, 36) == 0, c, "reserved not zero");
        check(getU32(page, 32) == FLINK_LAYOUT_VERSION, c, "bad layout version");
        check(getU64(page, 24) == fingerprint(c.fields()), c, "fingerprint mismatch");
        int rowCount = getU32(page, 12);
        int usedBytes = getU32(page, 16);
        check(rowCount == c.rows().size(), c, "row count mismatch");
        check(usedBytes == page.length, c, "usedBytes != page size");
        check(getU32(page, 20) == usedBytes, c, "capacity != usedBytes");

        int arity = c.fields().size();
        int cursor = PAGE_HEADER_BYTES;
        for (int r = 0; r < rowCount; r++) {
            int len = getU32(page, cursor);
            check(getU32(page, cursor + 4) == 0, c, "row flags not zero");
            int payloadStart = cursor + ROW_HEADER_BYTES;
            int recordEnd = payloadStart + align8(len);
            check(recordEnd <= usedBytes, c, "record extends past usedBytes");
            for (int i = payloadStart + len; i < recordEnd; i++) {
                check(page[i] == 0, c, "row padding not zero");
            }
            byte[] payload = Arrays.copyOfRange(page, payloadStart, payloadStart + len);
            BinaryRowData row = new BinaryRowData(arity);
            row.pointTo(MemorySegmentFactory.wrap(payload), 0, payload.length);
            assertRowEquals(c, c.rows().get(r), row, r);
            cursor = recordEnd;
        }
        check(cursor == usedBytes, c, "records do not end exactly at usedBytes");
    }

    private static void assertRowEquals(Case c, GenericRowData expected, BinaryRowData actual, int row) {
        check(expected.getRowKind() == actual.getRowKind(), c, "row " + row + ": RowKind differs");
        for (int i = 0; i < c.fields().size(); i++) {
            FieldDef f = c.fields().get(i);
            String what = "row " + row + ", field " + f.name();
            check(expected.isNullAt(i) == actual.isNullAt(i), c, what + ": nullability differs");
            if (expected.isNullAt(i)) {
                continue;
            }
            switch (f.tag()) {
                case TAG_BOOLEAN ->
                        check(expected.getBoolean(i) == actual.getBoolean(i), c, what);
                case TAG_TINYINT -> check(expected.getByte(i) == actual.getByte(i), c, what);
                case TAG_SMALLINT -> check(expected.getShort(i) == actual.getShort(i), c, what);
                case TAG_INT, TAG_DATE -> check(expected.getInt(i) == actual.getInt(i), c, what);
                case TAG_BIGINT -> check(expected.getLong(i) == actual.getLong(i), c, what);
                case TAG_FLOAT ->
                        check(
                                Float.floatToRawIntBits(expected.getFloat(i))
                                        == Float.floatToRawIntBits(actual.getFloat(i)),
                                c,
                                what);
                case TAG_DOUBLE ->
                        check(
                                Double.doubleToRawLongBits(expected.getDouble(i))
                                        == Double.doubleToRawLongBits(actual.getDouble(i)),
                                c,
                                what);
                case TAG_STRING -> check(expected.getString(i).equals(actual.getString(i)), c, what);
                case TAG_BINARY ->
                        check(Arrays.equals(expected.getBinary(i), actual.getBinary(i)), c, what);
                case TAG_DECIMAL ->
                        check(
                                expected.getDecimal(i, f.precision(), f.scale())
                                                .toBigDecimal()
                                                .compareTo(
                                                        actual.getDecimal(i, f.precision(), f.scale())
                                                                .toBigDecimal())
                                        == 0,
                                c,
                                what);
                default -> throw new IllegalStateException("unknown tag " + f.tag());
            }
        }
    }

    private static void check(boolean condition, Case c, String what) {
        if (!condition) {
            throw new IllegalStateException("fixture verification failed [" + c.name() + "]: " + what);
        }
    }

    // ------------------------------------------------------------------
    // Little-endian page writers/readers
    // ------------------------------------------------------------------

    private static int align8(int n) {
        return (n + 7) & ~7;
    }

    private static void putU16(byte[] b, int off, int v) {
        b[off] = (byte) v;
        b[off + 1] = (byte) (v >>> 8);
    }

    private static void putU32(byte[] b, int off, int v) {
        b[off] = (byte) v;
        b[off + 1] = (byte) (v >>> 8);
        b[off + 2] = (byte) (v >>> 16);
        b[off + 3] = (byte) (v >>> 24);
    }

    private static void putU64(byte[] b, int off, long v) {
        for (int i = 0; i < 8; i++) {
            b[off + i] = (byte) (v >>> (i * 8));
        }
    }

    private static int getU16(byte[] b, int off) {
        return (b[off] & 0xff) | ((b[off + 1] & 0xff) << 8);
    }

    private static int getU32(byte[] b, int off) {
        return (b[off] & 0xff)
                | ((b[off + 1] & 0xff) << 8)
                | ((b[off + 2] & 0xff) << 16)
                | ((b[off + 3] & 0xff) << 24);
    }

    private static long getU64(byte[] b, int off) {
        long v = 0;
        for (int i = 7; i >= 0; i--) {
            v = (v << 8) | (b[off + i] & 0xffL);
        }
        return v;
    }

    // ------------------------------------------------------------------
    // Field factories
    // ------------------------------------------------------------------

    private static FieldDef field(String name, String type, boolean nullable, LogicalType lt, int tag) {
        return new FieldDef(name, type, nullable, lt, tag, 0, 0);
    }

    private static FieldDef bool(String name) {
        return field(name, "boolean", true, new BooleanType(true), TAG_BOOLEAN);
    }

    private static FieldDef tinyint(String name) {
        return field(name, "tinyint", true, new TinyIntType(true), TAG_TINYINT);
    }

    private static FieldDef smallint(String name) {
        return field(name, "smallint", true, new SmallIntType(true), TAG_SMALLINT);
    }

    private static FieldDef integer(String name) {
        return field(name, "int", true, new IntType(true), TAG_INT);
    }

    private static FieldDef bigint(String name) {
        return field(name, "bigint", true, new BigIntType(true), TAG_BIGINT);
    }

    private static FieldDef float32(String name) {
        return field(name, "float", true, new FloatType(true), TAG_FLOAT);
    }

    private static FieldDef float64(String name) {
        return field(name, "double", true, new DoubleType(true), TAG_DOUBLE);
    }

    private static FieldDef date(String name) {
        return field(name, "date", true, new DateType(true), TAG_DATE);
    }

    private static FieldDef string(String name) {
        return field(name, "string", true, new VarCharType(true, VarCharType.MAX_LENGTH), TAG_STRING);
    }

    private static FieldDef binary(String name) {
        return field(name, "binary", true, new VarBinaryType(true, VarBinaryType.MAX_LENGTH), TAG_BINARY);
    }

    private static FieldDef decimal(String name, int precision, int scale) {
        return new FieldDef(
                name,
                "decimal(" + precision + "," + scale + ")",
                true,
                new DecimalType(true, precision, scale),
                TAG_DECIMAL,
                precision,
                scale);
    }

    // ------------------------------------------------------------------
    // Corpus construction
    // ------------------------------------------------------------------

    private static GenericRowData rowOf(int arity, Object... values) {
        GenericRowData row = new GenericRowData(arity);
        for (int i = 0; i < values.length; i++) {
            row.setField(i, values[i]);
        }
        return row;
    }

    private static StringData str(String s) {
        return StringData.fromString(s);
    }

    private static DecimalData dec(String value, int precision, int scale) {
        return DecimalData.fromBigDecimal(new BigDecimal(value), precision, scale);
    }

    private static byte[] filled(int len, int value) {
        byte[] b = new byte[len];
        Arrays.fill(b, (byte) value);
        return b;
    }

    private static Case allTypes() {
        List<FieldDef> fields =
                List.of(
                        bool("b"), tinyint("i8"), smallint("i16"), integer("i32"), bigint("i64"),
                        float32("f32"), float64("f64"), date("d"), string("s"), binary("bin"),
                        decimal("dec", 18, 2));
        List<GenericRowData> rows =
                List.of(
                        rowOf(11,
                                true, (byte) -128, (short) -32768, Integer.MIN_VALUE, Long.MIN_VALUE,
                                Float.intBitsToFloat(0x7fc00001),
                                Double.longBitsToDouble(0x7ff8000000000001L),
                                -719162, str("hello"), new byte[] {0, (byte) 0xff, 0x10},
                                dec("-1234567890123456.78", 18, 2)),
                        rowOf(11,
                                false, (byte) 127, (short) 32767, Integer.MAX_VALUE, Long.MAX_VALUE,
                                -0.0f, -0.0d, 20000, str(""), new byte[0],
                                dec("0.42", 18, 2)),
                        rowOf(11,
                                null, null, null, null, null,
                                null, null, null, null, null,
                                null),
                        rowOf(11,
                                null, (byte) 5, null, 42, null,
                                1.5f, null, 0, str("12345678"), filled(9, 0x61),
                                null));
        return new Case("all_types", fields, rows);
    }

    private static Case stringBounds() {
        List<FieldDef> fields = List.of(string("s"), binary("bin"));
        List<GenericRowData> rows = new ArrayList<>();
        for (int len : new int[] {0, 1, 6, 7, 8, 9, 100}) {
            rows.add(rowOf(2, str("x".repeat(len)), filled(len, 0xab)));
        }
        rows.add(rowOf(2, null, null));
        return new Case("string_bounds", fields, rows);
    }

    private static Case decimalCompact() {
        List<FieldDef> fields = List.of(decimal("d15", 15, 2), decimal("d18", 18, 0));
        List<GenericRowData> rows =
                List.of(
                        rowOf(2, dec("0.00", 15, 2), dec("0", 18, 0)),
                        rowOf(2, dec("-9999999999999.99", 15, 2), dec("-999999999999999999", 18, 0)),
                        rowOf(2, dec("9999999999999.99", 15, 2), dec("999999999999999999", 18, 0)),
                        rowOf(2, dec("-0.01", 15, 2), dec("-1", 18, 0)),
                        rowOf(2, dec("123456789.01", 15, 2), dec("1", 18, 0)),
                        rowOf(2, null, null));
        return new Case("decimal_compact", fields, rows);
    }

    private static Case dates() {
        List<FieldDef> fields = List.of(date("d"));
        List<GenericRowData> rows =
                List.of(
                        rowOf(1, -719162),
                        rowOf(1, 0),
                        rowOf(1, 1),
                        rowOf(1, -1),
                        rowOf(1, 20000),
                        rowOf(1, Integer.MIN_VALUE),
                        rowOf(1, Integer.MAX_VALUE),
                        rowOf(1, new Object[] {null}));
        return new Case("dates", fields, rows);
    }

    private static Case floatBits() {
        List<FieldDef> fields = List.of(float32("f"), float64("d"));
        List<GenericRowData> rows =
                List.of(
                        rowOf(2, Float.NaN, Double.NaN),
                        rowOf(2,
                                Float.intBitsToFloat(0x7fc00001),
                                Double.longBitsToDouble(0x7ff8000000000001L)),
                        rowOf(2, -0.0f, -0.0d),
                        rowOf(2, 0.0f, 0.0d),
                        rowOf(2, Float.POSITIVE_INFINITY, Double.POSITIVE_INFINITY),
                        rowOf(2, Float.NEGATIVE_INFINITY, Double.NEGATIVE_INFINITY),
                        rowOf(2, Float.MIN_VALUE, Double.MIN_VALUE),
                        rowOf(2, Float.MAX_VALUE, Double.MAX_VALUE),
                        rowOf(2, null, null));
        return new Case("float_bits", fields, rows);
    }

    private static Case arityCase(int arity) {
        List<FieldDef> fields = new ArrayList<>(arity);
        for (int i = 0; i < arity; i++) {
            fields.add(integer("f" + i));
        }
        List<GenericRowData> rows = new ArrayList<>(5);
        for (int r = 0; r < 5; r++) {
            GenericRowData row = new GenericRowData(arity);
            for (int i = 0; i < arity; i++) {
                if ((r + i) % 3 != 0) {
                    row.setField(i, i * 1000 + r);
                }
            }
            rows.add(row);
        }
        return new Case("arity_" + arity, fields, rows);
    }

    private static int epochDay(int year, int month, int day) {
        return (int) LocalDate.of(year, month, day).toEpochDay();
    }

    private static Case lineitemLike() {
        List<FieldDef> fields =
                List.of(
                        bigint("l_orderkey"), bigint("l_partkey"), bigint("l_suppkey"),
                        integer("l_linenumber"),
                        decimal("l_quantity", 15, 2), decimal("l_extendedprice", 15, 2),
                        decimal("l_discount", 15, 2), decimal("l_tax", 15, 2),
                        string("l_returnflag"), string("l_linestatus"),
                        date("l_shipdate"), date("l_commitdate"), date("l_receiptdate"),
                        string("l_shipinstruct"), string("l_shipmode"), string("l_comment"));
        List<GenericRowData> rows =
                List.of(
                        rowOf(16,
                                1L, 1552L, 93L, 1,
                                dec("17.00", 15, 2), dec("21168.23", 15, 2),
                                dec("0.04", 15, 2), dec("0.02", 15, 2),
                                str("N"), str("O"),
                                epochDay(1996, 3, 13), epochDay(1996, 2, 12), epochDay(1996, 3, 22),
                                str("DELIVER IN PERSON"), str("TRUCK"),
                                str("blithely regular ideas")),
                        rowOf(16,
                                1L, 674L, 75L, 2,
                                dec("36.00", 15, 2), dec("45983.16", 15, 2),
                                dec("0.09", 15, 2), dec("0.06", 15, 2),
                                str("N"), str("O"),
                                epochDay(1996, 4, 12), epochDay(1996, 2, 28), epochDay(1996, 4, 20),
                                str("TAKE BACK RETURN"), str("MAIL"),
                                str("carefully pending accounts")),
                        rowOf(16,
                                2L, 638L, 39L, 1,
                                dec("8.00", 15, 2), dec("13309.60", 15, 2),
                                dec("0.10", 15, 2), dec("0.02", 15, 2),
                                str("N"), str("O"),
                                epochDay(1996, 1, 29), epochDay(1996, 3, 5), epochDay(1996, 1, 31),
                                str("NONE"), str("REG AIR"),
                                str("slyly express foxes")),
                        // one row with nulls in nullable fields
                        rowOf(16,
                                3L, null, 42L, null,
                                dec("1.50", 15, 2), null,
                                dec("0.00", 15, 2), null,
                                str("R"), null,
                                epochDay(1998, 10, 11), null, epochDay(1998, 12, 1),
                                null, str("FOB"), null));
        return new Case("lineitem_like", fields, rows);
    }

    static List<Case> cases() {
        List<Case> cases = new ArrayList<>();
        cases.add(allTypes());
        cases.add(stringBounds());
        cases.add(decimalCompact());
        cases.add(dates());
        cases.add(floatBits());
        for (int arity : new int[] {0, 1, 56, 57, 120, 121}) {
            cases.add(arityCase(arity));
        }
        cases.add(lineitemLike());
        return cases;
    }
}
