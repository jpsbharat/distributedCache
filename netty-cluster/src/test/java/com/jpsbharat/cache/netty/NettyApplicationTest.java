package com.jpsbharat.cache.netty;

import com.jpsbharat.cache.common.model.Policy;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class NettyApplicationTest {
    @Test
    void createNettyApplicationWithoutStarting() {
        NettyApplication application = new NettyApplication("127.0.0.1", 19201,
                List.of("127.0.0.1:19201"), Policy.STRIPED_LRU, 10, 1000, 2);
        assertEquals(0, application.localSize());
    }
}
