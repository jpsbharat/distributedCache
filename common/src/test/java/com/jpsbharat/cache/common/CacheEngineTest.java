package com.jpsbharat.cache.common;

import com.jpsbharat.cache.common.model.CacheEngine;
import com.jpsbharat.cache.common.model.CacheMessage;
import com.jpsbharat.cache.common.model.Policy;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class CacheEngineTest {
    @Test
    void eachPolicyCreatesUsableEngine() {
        for (Policy policy : Policy.values()) {
            CacheEngine<String, String> engine = CacheEngine.create(policy, 10, 1000, 2);
            engine.put("key", "value", 1000);
            assertEquals("value", engine.get("key"));
            engine.remove("key");
            assertNull(engine.get("key"));
        }
    }

    @Test
    void cacheMessagePreservesFramingRoundTrip() {
        CacheMessage original = new CacheMessage("1", "PUT", "key", "value", 100, null, null);
        CacheMessage decoded = CacheMessage.fromJson(original.toJson());
        assertEquals(original.requestId(), decoded.requestId());
        assertEquals(original.value(), decoded.value());
    }

    @Test
    void standaloneLruShardImplementsCacheEngine() {
        LRUCache<String, String> shard = new LRUCache<>(2);
        shard.put("a", "1", 1000);
        shard.put("b", "2", 1000);
        assertEquals("1", shard.get("a"));
        shard.remove("a");
        assertNull(shard.get("a"));
        assertEquals(1, shard.size());
    }

    @Test
    void standaloneLfuShardImplementsCacheEngine() {
        LFUCache<String, String> shard = new LFUCache<>(2);
        shard.put("a", "1", 1000);
        shard.put("b", "2", 1000);
        assertEquals("1", shard.get("a"));
        shard.put("c", "3", 1000);
        assertEquals(2, shard.size());
    }

    @Test
    void consistentHashRingReturnsNodes() {
        ConsistentHashRing ring = new ConsistentHashRing(64);
        ring.addNode("127.0.0.1:9101");
        ring.addNode("127.0.0.1:9102");
        assertNotNull(ring.getOwnerNode("customer-1"));
        assertEquals(2, ring.getAllNodes().size());
    }
}
