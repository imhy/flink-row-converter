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
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.junit.jupiter.api.Test;

class ProfilerControllerTest {
    @Test
    void offModeNeverTouchesTheNativeAgent() {
        ProfilerController controller = new ProfilerController("off", null);
        controller.beforeMeasuredJob();
        controller.afterMeasuredJob();
        assertFalse(controller.active());
        assertEquals("disabled", controller.status());
        assertEquals(-1, controller.outputBytes());
    }
}
