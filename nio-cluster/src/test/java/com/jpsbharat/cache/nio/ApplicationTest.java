package com.jpsbharat.cache.nio;

import com.jpsbharat.cache.common.model.Policy;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ApplicationTest {
    @Test
    void createApplicationWithoutStarting() {
        Application application = new Application("127.0.0.1", 19101, List.of("127.0.0.1:19101"),
                Policy.STRIPED_LRU, 10, 1000, 2);
        assertEquals(0, application.localSize());
    }
}
