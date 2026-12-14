package com.jpsbharat.cache.model;

import com.jpsbharat.cache.common.*;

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
            case LRU -> new LRUCache<>(capacity);
            case LFU -> new LFUCache<>(capacity);
            case STRIPED_LRU -> new ConcurrentLRUCache<>(capacity, defaultTtlMillis, concurrency);
            case STRIPED_LFU -> new ConcurrentLFUCache<>(capacity, defaultTtlMillis, concurrency);
            case BUFFERED_LRU -> new BufferedConcurrentLRUCache<>(capacity, defaultTtlMillis);
            case BUFFERED_LFU -> new BufferedConcurrentLFUCache<>(capacity, defaultTtlMillis);
        };
    }
}

