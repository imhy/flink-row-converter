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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import one.profiler.AsyncProfiler;

/** Best-effort async-profiler control around only the measured Flink job. */
final class ProfilerController {
    static final String OFF = "off";
    static final String CPU = "async-cpu";
    static final String ALLOC = "async-alloc";
    static final String NATIVE_MEMORY = "native-mem";

    private static final List<String> ERROR_MARKERS =
            List.of(
                    "error",
                    "failed",
                    "could not",
                    "perf_event_open",
                    "permission denied",
                    "no such file",
                    "already running",
                    "is not started");

    private final String mode;
    private final Path output;
    private String status;
    private String error;
    private long outputBytes = -1;

    ProfilerController(String mode, Path output) {
        this.mode = validateMode(mode);
        if (!OFF.equals(this.mode) && output == null) {
            throw new IllegalArgumentException("profile output is required for mode " + mode);
        }
        this.output = output == null ? null : output.toAbsolutePath();
        if (this.output != null && this.output.toString().contains(",")) {
            throw new IllegalArgumentException("profile output path must not contain a comma");
        }
        this.status = active() ? "ready" : "disabled";
    }

    static String validateMode(String mode) {
        return switch (mode) {
            case OFF, CPU, ALLOC, NATIVE_MEMORY -> mode;
            default ->
                    throw new IllegalArgumentException(
                            "profile mode must be off, async-cpu, async-alloc, or native-mem");
        };
    }

    boolean active() {
        return !OFF.equals(mode);
    }

    void beforeMeasuredJob() {
        if (!active()) {
            return;
        }
        try {
            Path parent = output.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            String event =
                    switch (mode) {
                        case CPU -> "cpu";
                        case ALLOC -> "alloc";
                        case NATIVE_MEMORY -> "nativemem";
                        default -> throw new IllegalStateException("unexpected profile mode " + mode);
                    };
            String interval = CPU.equals(mode) ? "1ms" : "1m";
            String response = AsyncProfiler.getInstance().execute("start,event=" + event + ",interval=" + interval);
            checkResponse("start", response);
            if (!"failed".equals(status)) {
                status = "running";
            }
        } catch (Throwable failure) {
            fail("start failed: " + describe(failure));
            kernelHintIfRelevant(error);
        }
    }

    void afterMeasuredJob() {
        if (!active() || !"running".equals(status)) {
            return;
        }
        try {
            String response =
                    AsyncProfiler.getInstance()
                            .execute("stop,file=" + output + ",flamegraph");
            checkResponse("stop", response);
            if ("failed".equals(status)) {
                return;
            }
            if (!Files.isRegularFile(output)) {
                fail("profile output file was not written: " + output);
                return;
            }
            outputBytes = Files.size(output);
            if (outputBytes < 1024) {
                fail("profile output is suspiciously small (" + outputBytes + " bytes): " + output);
                return;
            }
            status = "ok";
        } catch (Throwable failure) {
            fail("stop failed: " + describe(failure));
        }
    }

    String mode() {
        return mode;
    }

    String status() {
        return status;
    }

    Path output() {
        return output;
    }

    long outputBytes() {
        return outputBytes;
    }

    String error() {
        return error;
    }

    private void checkResponse(String operation, String response) {
        String text = response == null ? "" : response.trim();
        String lower = text.toLowerCase(Locale.ROOT);
        if (!text.isEmpty() && ERROR_MARKERS.stream().anyMatch(lower::contains)) {
            fail(operation + " failed: " + text);
        }
    }

    private void fail(String message) {
        status = "failed";
        error = message;
        System.err.println("[flink-row-converter] profile: " + message);
    }

    private static String describe(Throwable failure) {
        Throwable cause = failure;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause.getClass().getSimpleName() + ": " + String.valueOf(cause.getMessage());
    }

    private static void kernelHintIfRelevant(String message) {
        String lower = message.toLowerCase(Locale.ROOT);
        if (lower.contains("perf_event_open")
                || lower.contains("permission denied")
                || lower.contains("perf_event_paranoid")) {
            System.err.println(
                    "[flink-row-converter] profile hint: check kernel.perf_event_paranoid and kernel.kptr_restrict");
        }
    }
}
