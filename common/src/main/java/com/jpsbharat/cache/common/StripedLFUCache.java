package com.jpsbharat.cache.common;

import com.jpsbharat.cache.common.model.CacheEngine;
import com.jpsbharat.cache.common.model.Policy;

import java.util.*;
import java.util.concurrent.locks.ReentrantLock;

public class StripedLFUCache<K, V> implements CacheEngine<K, V> {

    private static class CacheEntry<V> {
        V value;
        int freq = 1;
        long expiryTime;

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

    private static class LFUShard<K, V> {
        private final int capacity;
        private int minFreq = 0;
        private final Map<K, CacheEntry<V>> keyMap = new HashMap<>();
        private final Map<Integer, LinkedHashSet<K>> freqMap = new HashMap<>();
        private final ReentrantLock lock = new ReentrantLock();

        LFUShard(int capacity) {
            this.capacity = capacity;
        }

        V get(K key) {
            lock.lock();
            try {
                CacheEntry<V> entry = keyMap.get(key);
                if (entry == null) {
                    return null;
                }
                if (entry.isExpired()) {
                    removeInternal(key, entry);
                    return null;
                }
                updateFrequency(key, entry);
                return entry.value;
            } finally {
                lock.unlock();
            }
        }

        void put(K key, V value, long ttlMillis) {
            lock.lock();
            try {
                CacheEntry<V> existing = keyMap.get(key);
                if (existing != null) {
                    existing.value = value;
                    existing.expiryTime = ttlMillis > 0
                            ? System.currentTimeMillis() + ttlMillis
                            : Long.MAX_VALUE;
                    updateFrequency(key, existing);
                    return;
                }

                if (keyMap.size() >= capacity) {
                    evict();
                }

                keyMap.put(key, new CacheEntry<>(value, ttlMillis));
                minFreq = 1;
                freqMap.computeIfAbsent(1, k -> new LinkedHashSet<>()).add(key);
            } finally {
                lock.unlock();
            }
        }

        void remove(K key) {
            lock.lock();
            try {
                CacheEntry<V> entry = keyMap.get(key);
                if (entry != null) {
                    removeInternal(key, entry);
                }
            } finally {
                lock.unlock();
            }
        }

        int size() {
            lock.lock();
            try {
                return keyMap.size();
            } finally {
                lock.unlock();
            }
        }

        private void updateFrequency(K key, CacheEntry<V> entry) {
            int oldFreq = entry.freq;
            LinkedHashSet<K> oldBucket = freqMap.get(oldFreq);
            oldBucket.remove(key);

            if (oldFreq == minFreq && oldBucket.isEmpty()) {
                minFreq++;
            }

            entry.freq++;
            freqMap.computeIfAbsent(entry.freq, k -> new LinkedHashSet<>()).add(key);
        }

        private void evict() {
            for (Map.Entry<K, CacheEntry<V>> e : keyMap.entrySet()) {
                if (e.getValue().isExpired()) {
                    removeInternal(e.getKey(), e.getValue());
                    return;
                }
            }

            LinkedHashSet<K> minBucket = freqMap.get(minFreq);
            while (minBucket == null || minBucket.isEmpty()) {
                minFreq++;
                minBucket = freqMap.get(minFreq);
            }

            K victim = minBucket.iterator().next();
            minBucket.remove(victim);
            keyMap.remove(victim);
        }

        private void removeInternal(K key, CacheEntry<V> entry) {
            keyMap.remove(key);
            LinkedHashSet<K> bucket = freqMap.get(entry.freq);
            if (bucket != null) {
                bucket.remove(key);
            }
        }
    }

    private final LFUShard<K, V>[] shards;
    private final long defaultTtlMillis;

    @SuppressWarnings("unchecked")
    public StripedLFUCache(int totalCapacity, long defaultTtlMillis, int concurrencyLevel) {
        if (concurrencyLevel <= 0) {
            throw new IllegalArgumentException("Concurrency level must be > 0");
        }
        this.defaultTtlMillis = defaultTtlMillis;
        this.shards = new LFUShard[concurrencyLevel];

        int baseCap = totalCapacity / concurrencyLevel;
        int remainder = totalCapacity % concurrencyLevel;
        for (int i = 0; i < concurrencyLevel; i++) {
            int cap = baseCap + (i < remainder ? 1 : 0);
            shards[i] = new LFUShard<>(Math.max(1, cap));
        }
    }

    private LFUShard<K, V> shardFor(K key) {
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
        return Arrays.stream(shards).mapToInt(LFUShard::size).sum();
    }

    @Override
    public String policyName() {
        return Policy.STRIPED_LFU.name();
    }
}

