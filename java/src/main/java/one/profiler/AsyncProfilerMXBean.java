/*
 * Copyright The async-profiler authors
 * SPDX-License-Identifier: Apache-2.0
 * Modified by the flink-row-converter project; see META-INF/NOTICE.async-profiler.
 */
package one.profiler;

import java.io.IOException;

/** Minimal async-profiler Java API used by the benchmark controller. */
public interface AsyncProfilerMXBean {
    String execute(String command) throws IllegalArgumentException, IOException;

    String getVersion();
}
