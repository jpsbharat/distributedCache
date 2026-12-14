package com.jpsbharat.cache.client;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;

class DistributedCacheClientTest {
    @Test
    void rejectEmptyBootstrapNodes() {
        assertThrows(IllegalArgumentException.class, () -> new DistributedCacheClient(List.of()));
    }
}
