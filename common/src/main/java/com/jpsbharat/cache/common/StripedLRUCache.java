package com.jpsbharat.cache.common;

import com.jpsbharat.cache.common.model.CacheEngine;
import com.jpsbharat.cache.common.model.Policy;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

public class StripedLRUCache<K, V> implements CacheEngine<K, V> {

    private static class CacheEntry<V> {
        final V value;
        final long expiryTime;

        CacheEntry(V value, long ttlMillis) {
            this.value = value;
            this.expiryTime = ttlMillis > 0
                    ? System.currentTimeMillis() + ttlMillis
                    : Long.MAX_VALUE;
        }

        boolean isExpired() {
            return System.currentTimeMillis() > expiryTime;
        }
    }

    private static class LRUShard<K, V> {
        private final int capacity;
        private final LinkedHashMap<K, CacheEntry<V>> map;
        private final ReentrantLock lock = new ReentrantLock();

        LRUShard(int capacity) {
            this.capacity = capacity;
            this.map = new LinkedHashMap<>(capacity, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<K, CacheEntry<V>> eldest) {
                    return size() > LRUShard.this.capacity;
                }
            };
        }

        V get(K key) {
            lock.lock();
            try {
                CacheEntry<V> entry = map.get(key);
                if (entry == null) {
                    return null;
                }
                if (entry.isExpired()) {
                    map.remove(key);
                    return null;
                }
                return entry.value;
            } finally {
                lock.unlock();
            }
        }

        void put(K key, V value, long ttlMillis) {
            lock.lock();
            try {
                map.put(key, new CacheEntry<>(value, ttlMillis));
            } finally {
                lock.unlock();
            }
        }

        void remove(K key) {
            lock.lock();
            try {
                map.remove(key);
            } finally {
                lock.unlock();
            }
        }

        int size() {
            lock.lock();
            try {
                return map.size();
            } finally {
                lock.unlock();
            }
        }
    }

    private final LRUShard<K, V>[] shards;
    private final long defaultTtlMillis;

    @SuppressWarnings("unchecked")
    public StripedLRUCache(int totalCapacity, long defaultTtlMillis, int concurrencyLevel) {
        if (concurrencyLevel <= 0) {
            throw new IllegalArgumentException("Concurrency level must be > 0");
        }
        this.defaultTtlMillis = defaultTtlMillis;
        this.shards = new LRUShard[concurrencyLevel];

        int baseCap = totalCapacity / concurrencyLevel;
        int remainder = totalCapacity % concurrencyLevel;
        for (int i = 0; i < concurrencyLevel; i++) {
            int cap = baseCap + (i < remainder ? 1 : 0);
            shards[i] = new LRUShard<>(Math.max(1, cap));
        }
    }

    private LRUShard<K, V> shardFor(K key) {
        Objects.requireNonNull(key, "Key cannot be null");
        int h = key.hashCode();
        int spread = (h ^ (h >>> 16)) & 0x7fffffff;
        return shards[spread % shards.length];
    }

    @Override
    public V get(K key) {
        return shardFor(key).get(key);
    }

    @Override
    public void put(K key, V value, long ttlMillis) {
        long effectiveTtl = ttlMillis > 0 ? ttlMillis : defaultTtlMillis;
        shardFor(key).put(key, value, effectiveTtl);
    }

    @Override
    public void remove(K key) {
        shardFor(key).remove(key);
    }

    @Override
    public int size() {
        return Arrays.stream(shards).mapToInt(LRUShard::size).sum();
    }

    @Override
    public String policyName() {
        return Policy.STRIPED_LRU.name();
    }
}

