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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class E2eBenchOptionsTest {
    @Test
    void defaultsToUnprofiledAndZeroWarmups() {
        E2eBench.Options options =
                E2eBench.parseOptions(
                        new String[] {"input.parquet", "output.parquet", "report.properties", "--lean"});
        assertEquals(0, options.warmups());
        assertEquals(59_986_052L, options.expectedRows());
        assertEquals("off", options.profileMode());
        assertEquals(null, options.profileOutput());
        assertEquals(PipelineOptions.DEFAULT, options.pipelineOptions());
    }

    @Test
    void parsesPipelineSweepOptions() {
        E2eBench.Options options =
                E2eBench.parseOptions(
                        new String[] {
                            "input.parquet",
                            "output.parquet",
                            "report.properties",
                            "--lean",
                            "--reader-batch-rows",
                            "8192",
                            "--writer-batch-rows",
                            "32768",
                            "--page-bytes",
                            "16777216",
                            "--max-row-group-rows",
                            "2000000",
                            "--max-row-group-bytes",
                            "134217728",
                            "--dictionary-policy",
                            "off",
                            "--kernel",
                            "scalar",
                            "--read-ahead",
                            "true",
                            "--expected-rows",
                            "6001215"
                        });
        assertEquals(
                new PipelineOptions(
                        8192,
                        32768,
                        16777216,
                        2000000,
                        134217728,
                        "off",
                        "scalar",
                        true),
                options.pipelineOptions());
        assertEquals(6_001_215L, options.expectedRows());
    }

    @Test
    void parsesTimedProfileAfterWarmupsAndDerivesOutput() {
        E2eBench.Options options =
                E2eBench.parseOptions(
                        new String[] {
                            "input.parquet",
                            "output.parquet",
                            "report.properties",
                            "--validation",
                            "2",
                            "--profile",
                            "async-cpu"
                        });
        assertEquals(2, options.warmups());
        assertEquals("async-cpu", options.profileMode());
        assertNotNull(options.profileOutput());
    }

    @Test
    void acceptsAdaptiveDictionaryPolicy() {
        E2eBench.Options options =
                E2eBench.parseOptions(
                        new String[] {
                            "input.parquet",
                            "output.parquet",
                            "report.properties",
                            "--lean",
                            "--dictionary-policy",
                            "adaptive"
                        });
        assertEquals("adaptive", options.pipelineOptions().dictionaryPolicy());
    }

    @Test
    void rejectsBadProfileCombinations() {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        E2eBench.parseOptions(
                                new String[] {
                                    "in", "out", "report", "--lean", "--profile", "bogus"
                                }));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        E2eBench.parseOptions(
                                new String[] {
                                    "in", "out", "report", "--lean", "--profile-out", "cpu.html"
                                }));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        E2eBench.parseOptions(
                                new String[] {
                                    "in",
                                    "out",
                                    "report",
                                    "--lean",
                                    "--dictionary-policy",
                                    "selective"
                                }));
    }
}
