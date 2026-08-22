/*
 * Copyright The async-profiler authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * Minimal source-compatible subset of async-profiler's one.profiler API.
 * The native agent is supplied externally with -agentpath and is not a Maven
 * or runtime dependency of flink-row-converter.
 * Modified by the flink-row-converter project; see META-INF/NOTICE.async-profiler.
 */
package one.profiler;

import java.io.IOException;

public final class AsyncProfiler implements AsyncProfilerMXBean {
    private static AsyncProfiler instance;

    private AsyncProfiler() {}

    public static synchronized AsyncProfiler getInstance() {
        if (instance == null) {
            instance = new AsyncProfiler();
        }
        return instance;
    }

    @Override
    public String execute(String command) throws IllegalArgumentException, IOException {
        if (command == null) {
            throw new NullPointerException("command");
        }
        return execute0(command);
    }

    @Override
    public String getVersion() {
        try {
            return execute0("version").trim();
        } catch (Throwable ignored) {
            return null;
        }
    }

    private native String execute0(String command) throws IllegalArgumentException, IOException;
}
