package com.jpsbharat.cache.common.model;

import com.jpsbharat.cache.common.BufferedConcurrentLFUCache;
import com.jpsbharat.cache.common.BufferedConcurrentLRUCache;
import com.jpsbharat.cache.common.ConcurrentLFUCache;
import com.jpsbharat.cache.common.ConcurrentLRUCache;

public interface CacheEngine<K, V> {
    V get(K key);

    void put(K key, V value, long ttlMillis);

    void remove(K key);

    int size();

    String policyName();

    static CacheEngine<String, String> create(
            Policy policy,
            int capacity,
            long defaultTtlMillis,
            int concurrency
    ) {
        return switch (policy) {
            case STRIPED_LRU -> new ConcurrentLRUCache<>(capacity, defaultTtlMillis, concurrency);
            case STRIPED_LFU -> new ConcurrentLFUCache<>(capacity, defaultTtlMillis, concurrency);
            case BUFFERED_LRU -> new BufferedConcurrentLRUCache<>(capacity, defaultTtlMillis);
            case BUFFERED_LFU -> new BufferedConcurrentLFUCache<>(capacity, defaultTtlMillis);
        };
    }
}

