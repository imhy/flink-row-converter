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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Generates the complete fixture corpus into a temp directory; generation includes full
 * envelope + row-value verification on the Java side ({@code RowDataSerializer.toBinaryRow}
 * output re-read through {@code BinaryRowData} getters).
 */
class FixtureGeneratorTest {

    private static final List<String> EXPECTED_CASES =
            List.of(
                    "all_types", "string_bounds", "decimal_compact", "dates", "float_bits",
                    "arity_0", "arity_1", "arity_56", "arity_57", "arity_120", "arity_121",
                    "lineitem_like");

    @Test
    void generatesAndVerifiesAllCases(@TempDir Path tmp) throws Exception {
        FixtureGenerator.generate(tmp);
        for (String name : EXPECTED_CASES) {
            assertTrue(Files.exists(tmp.resolve(name + ".schema")), name + ".schema missing");
            assertTrue(Files.exists(tmp.resolve(name + ".page")), name + ".page missing");
            assertTrue(Files.size(tmp.resolve(name + ".page")) > 40, name + ".page too small");
        }
    }
}
