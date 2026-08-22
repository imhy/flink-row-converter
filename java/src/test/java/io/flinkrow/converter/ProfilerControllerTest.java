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
