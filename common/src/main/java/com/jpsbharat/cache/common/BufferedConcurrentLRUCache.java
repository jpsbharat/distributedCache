package com.jpsbharat.cache.common;

import com.jpsbharat.cache.common.model.CacheEngine;
import com.jpsbharat.cache.common.model.Policy;

import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class BufferedConcurrentLRUCache<K, V> implements CacheEngine<K, V> {

    private static class CacheEntry<V> {
        volatile V value;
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
    private final ConcurrentHashMap<K, CacheEntry<V>> map = new ConcurrentHashMap<>();
    private final Queue<K> readBuffer = new ConcurrentLinkedQueue<>();
    private final AtomicInteger bufferSize = new AtomicInteger(0);

    private final LinkedHashSet<K> accessOrder = new LinkedHashSet<>();
    private final ReentrantLock evictionLock = new ReentrantLock();

    public BufferedConcurrentLRUCache(int capacity, long defaultTtlMillis) {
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
                touch(key);
                return;
            }

            while (map.size() >= capacity && !accessOrder.isEmpty()) {
                K eldest = accessOrder.iterator().next();
                accessOrder.remove(eldest);
                map.remove(eldest);
            }

            map.put(key, new CacheEntry<>(value, effectiveTtl));
            accessOrder.add(key);
        } finally {
            evictionLock.unlock();
        }
    }

    @Override
    public void remove(K key) {
        Objects.requireNonNull(key, "Key cannot be null");
        evictionLock.lock();
        try {
            map.remove(key);
            accessOrder.remove(key);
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
        return Policy.BUFFERED_LRU.name();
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
            if (map.containsKey(key)) {
                touch(key);
            }
        }
    }

    private void touch(K key) {
        accessOrder.remove(key);
        accessOrder.add(key);
    }
}

