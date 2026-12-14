package com.jpsbharat.cache.common;

import com.jpsbharat.cache.common.model.CacheEngine;
import com.jpsbharat.cache.common.model.Policy;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class BufferedConcurrentLFUCache<K, V> implements CacheEngine<K, V> {

    private static class CacheEntry<V> {
        volatile V value;
        int freq = 1;
        volatile long expiryTime;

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

    private static final int BUFFER_THRESHOLD = 64;

    private final int capacity;
    private final long defaultTtlMillis;
    private int minFreq = 0;

    private final ConcurrentHashMap<K, CacheEntry<V>> map = new ConcurrentHashMap<>();
    private final Queue<K> readBuffer = new ConcurrentLinkedQueue<>();
    private final AtomicInteger bufferSize = new AtomicInteger(0);

    private final Map<Integer, LinkedHashSet<K>> freqMap = new HashMap<>();
    private final ReentrantLock evictionLock = new ReentrantLock();

    public BufferedConcurrentLFUCache(int capacity, long defaultTtlMillis) {
        this.capacity = capacity;
        this.defaultTtlMillis = defaultTtlMillis;
    }

    @Override
    public V get(K key) {
        Objects.requireNonNull(key, "Key cannot be null");
        if (capacity <= 0) {
            return null;
        }

        CacheEntry<V> entry = map.get(key);
        if (entry == null) {
            return null;
        }

        if (entry.isExpired()) {
            remove(key);
            return null;
        }

        recordAccess(key);
        return entry.value;
    }

    @Override
    public void put(K key, V value, long ttlMillis) {
        Objects.requireNonNull(key, "Key cannot be null");
        if (capacity <= 0) {
            return;
        }

        long effectiveTtl = ttlMillis > 0 ? ttlMillis : defaultTtlMillis;
        CacheEntry<V> existing = map.get(key);
        if (existing != null) {
            existing.value = value;
            existing.expiryTime = effectiveTtl > 0
                    ? System.currentTimeMillis() + effectiveTtl
                    : Long.MAX_VALUE;
            recordAccess(key);
            return;
        }

        evictionLock.lock();
        try {
            drainReadBuffer();

            CacheEntry<V> doubleCheck = map.get(key);
            if (doubleCheck != null) {
                doubleCheck.value = value;
                doubleCheck.expiryTime = effectiveTtl > 0
                        ? System.currentTimeMillis() + effectiveTtl
                        : Long.MAX_VALUE;
                updateFrequency(key, doubleCheck);
                return;
            }

            if (map.size() >= capacity) {
                evict();
            }

            map.put(key, new CacheEntry<>(value, effectiveTtl));
            minFreq = 1;
            freqMap.computeIfAbsent(1, k -> new LinkedHashSet<>()).add(key);
        } finally {
            evictionLock.unlock();
        }
    }

    @Override
    public void remove(K key) {
        Objects.requireNonNull(key, "Key cannot be null");
        evictionLock.lock();
        try {
            CacheEntry<V> removed = map.remove(key);
            if (removed != null) {
                LinkedHashSet<K> bucket = freqMap.get(removed.freq);
                if (bucket != null) {
                    bucket.remove(key);
                }
            }
        } finally {
            evictionLock.unlock();
        }
    }

    @Override
    public int size() {
        return map.size();
    }

    @Override
    public String policyName() {
        return Policy.BUFFERED_LFU.name();
    }

    private void recordAccess(K key) {
        readBuffer.offer(key);
        if (bufferSize.incrementAndGet() >= BUFFER_THRESHOLD && evictionLock.tryLock()) {
            try {
                drainReadBuffer();
            } finally {
                evictionLock.unlock();
            }
        }
    }

    private void drainReadBuffer() {
        K key;
        while ((key = readBuffer.poll()) != null) {
            bufferSize.decrementAndGet();
            CacheEntry<V> entry = map.get(key);
            if (entry != null) {
                updateFrequency(key, entry);
            }
        }
    }

    private void updateFrequency(K key, CacheEntry<V> entry) {
        int oldFreq = entry.freq;
        LinkedHashSet<K> oldBucket = freqMap.get(oldFreq);
        if (oldBucket != null) {
            oldBucket.remove(key);
            if (oldFreq == minFreq && oldBucket.isEmpty()) {
                minFreq++;
            }
        }
        entry.freq++;
        freqMap.computeIfAbsent(entry.freq, k -> new LinkedHashSet<>()).add(key);
    }

    private void evict() {
        for (Map.Entry<K, CacheEntry<V>> e : map.entrySet()) {
            if (e.getValue().isExpired()) {
                K expKey = e.getKey();
                CacheEntry<V> expEntry = map.remove(expKey);
                if (expEntry != null) {
                    LinkedHashSet<K> bucket = freqMap.get(expEntry.freq);
                    if (bucket != null) {
                        bucket.remove(expKey);
                    }
                }
                return;
            }
        }

        LinkedHashSet<K> minBucket = freqMap.get(minFreq);
        while (minBucket == null || minBucket.isEmpty()) {
            minFreq++;
            minBucket = freqMap.get(minFreq);
        }

        K evictKey = minBucket.iterator().next();
        minBucket.remove(evictKey);
        map.remove(evictKey);
    }
}

