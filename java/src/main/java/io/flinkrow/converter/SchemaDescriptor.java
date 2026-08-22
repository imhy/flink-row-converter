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

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.BooleanType;
import org.apache.flink.table.types.logical.DateType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.DoubleType;
import org.apache.flink.table.types.logical.FloatType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.SmallIntType;
import org.apache.flink.table.types.logical.TinyIntType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;

/** Strict parser for the native schema/control-plane descriptor. */
public final class SchemaDescriptor implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String canonical;
    private final RowType rowType;

    private SchemaDescriptor(String canonical, RowType rowType) {
        this.canonical = canonical;
        this.rowType = rowType;
    }

    public static SchemaDescriptor parse(String text) {
        if (text == null || text.isEmpty()) {
            throw new IllegalArgumentException("schema descriptor is empty");
        }
        String[] lines = text.split("\\n", -1);
        int contentLines = lines.length;
        if (lines[lines.length - 1].isEmpty()) {
            contentLines--;
        }
        if (contentLines == 0 || !lines[0].startsWith("arity=")) {
            throw new IllegalArgumentException("descriptor must start with exactly one arity=N header");
        }
        final int arity;
        try {
            arity = Integer.parseInt(lines[0].substring("arity=".length()));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid arity header: " + lines[0], e);
        }
        if (arity < 0 || contentLines != arity + 1) {
            throw new IllegalArgumentException(
                    "descriptor arity " + arity + " does not match " + (contentLines - 1) + " fields");
        }
        List<RowType.RowField> fields = new ArrayList<>(arity);
        Set<String> names = new HashSet<>();
        for (int i = 1; i < contentLines; i++) {
            String line = lines[i];
            int first = line.indexOf(',');
            int last = line.lastIndexOf(',');
            if (first <= 0 || last <= first) {
                throw new IllegalArgumentException("invalid field line " + (i + 1) + ": " + line);
            }
            String name = line.substring(0, first);
            if (!names.add(name)) {
                throw new IllegalArgumentException("duplicate field name: " + name);
            }
            String typeName = line.substring(first + 1, last);
            String nullableName = line.substring(last + 1);
            boolean nullable;
            if ("true".equals(nullableName)) {
                nullable = true;
            } else if ("false".equals(nullableName)) {
                nullable = false;
            } else {
                throw new IllegalArgumentException("invalid nullability: " + nullableName);
            }
            LogicalType type = parseType(typeName).copy(nullable);
            fields.add(new RowType.RowField(name, type));
        }
        RowType rowType = new RowType(false, fields);
        return new SchemaDescriptor(serialize(rowType), rowType);
    }

    private static LogicalType parseType(String name) {
        return switch (name) {
            case "boolean" -> new BooleanType();
            case "tinyint" -> new TinyIntType();
            case "smallint" -> new SmallIntType();
            case "int" -> new IntType();
            case "bigint" -> new BigIntType();
            case "float" -> new FloatType();
            case "double" -> new DoubleType();
            case "date" -> new DateType();
            case "string" -> new VarCharType(VarCharType.MAX_LENGTH);
            case "binary" -> new VarBinaryType(VarBinaryType.MAX_LENGTH);
            default -> parseDecimal(name);
        };
    }

    private static LogicalType parseDecimal(String name) {
        if (!name.startsWith("decimal(") || !name.endsWith(")")) {
            throw new IllegalArgumentException("unsupported type: " + name);
        }
        String[] values = name.substring(8, name.length() - 1).split(",", -1);
        if (values.length != 2) {
            throw new IllegalArgumentException("invalid decimal type: " + name);
        }
        try {
            int precision = Integer.parseInt(values[0]);
            int scale = Integer.parseInt(values[1]);
            if (precision < 1 || precision > 18 || scale < 0 || scale > precision) {
                throw new IllegalArgumentException("unsupported compact decimal: " + name);
            }
            return new DecimalType(precision, scale);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid decimal type: " + name, e);
        }
    }

    public static String serialize(RowType rowType) {
        StringBuilder out = new StringBuilder("arity=").append(rowType.getFieldCount()).append('\n');
        for (RowType.RowField field : rowType.getFields()) {
            out.append(field.getName())
                    .append(',')
                    .append(typeName(field.getType()))
                    .append(',')
                    .append(field.getType().isNullable())
                    .append('\n');
        }
        return out.toString();
    }

    private static String typeName(LogicalType type) {
        return switch (type.getTypeRoot()) {
            case BOOLEAN -> "boolean";
            case TINYINT -> "tinyint";
            case SMALLINT -> "smallint";
            case INTEGER -> "int";
            case BIGINT -> "bigint";
            case FLOAT -> "float";
            case DOUBLE -> "double";
            case DATE -> "date";
            case VARCHAR -> "string";
            case VARBINARY -> "binary";
            case DECIMAL -> {
                DecimalType decimal = (DecimalType) type;
                yield "decimal(" + decimal.getPrecision() + "," + decimal.getScale() + ")";
            }
            default -> throw new IllegalArgumentException("unsupported logical type: " + type);
        };
    }

    public RowType rowType() {
        return rowType;
    }

    public String canonical() {
        return canonical;
    }

    public long fingerprint() {
        long hash = 0xcbf29ce484222325L;
        hash = feed(hash, new byte[] {'F', 'R', 'C', '1'});
        for (RowType.RowField field : rowType.getFields()) {
            LogicalType type = field.getType();
            byte[] tag = switch (type.getTypeRoot()) {
                case BOOLEAN -> new byte[] {1};
                case TINYINT -> new byte[] {2};
                case SMALLINT -> new byte[] {3};
                case INTEGER -> new byte[] {4};
                case BIGINT -> new byte[] {5};
                case FLOAT -> new byte[] {6};
                case DOUBLE -> new byte[] {7};
                case DATE -> new byte[] {8};
                case VARCHAR -> new byte[] {9};
                case VARBINARY -> new byte[] {10};
                case DECIMAL -> {
                    DecimalType decimal = (DecimalType) type;
                    yield new byte[] {11, (byte) decimal.getPrecision(), (byte) decimal.getScale()};
                }
                default -> throw new IllegalArgumentException("unsupported logical type: " + type);
            };
            hash = feed(hash, tag);
            hash = feed(hash, new byte[] {(byte) (type.isNullable() ? 1 : 0)});
        }
        return hash;
    }

    private static long feed(long hash, byte[] bytes) {
        for (byte value : bytes) {
            hash ^= value & 0xffL;
            hash *= 0x100000001b3L;
        }
        return hash;
    }
}
