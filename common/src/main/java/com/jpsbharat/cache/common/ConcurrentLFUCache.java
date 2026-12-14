package com.jpsbharat.cache.common;

import com.jpsbharat.cache.common.model.CacheEngine;
import com.jpsbharat.cache.common.model.Policy;

import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

public class ConcurrentLFUCache<K, V> implements CacheEngine<K, V> {

    private final LFUCache<K, V>[] shards;
    private final ReentrantLock[] shardLocks;
    private final long defaultTtlMillis;

    @SuppressWarnings("unchecked")
    public ConcurrentLFUCache(int totalCapacity, long defaultTtlMillis, int concurrencyLevel) {
        if (concurrencyLevel <= 0) {
            throw new IllegalArgumentException("Concurrency level must be > 0");
        }
        this.defaultTtlMillis = defaultTtlMillis;
        this.shards = new LFUCache[concurrencyLevel];
        this.shardLocks = new ReentrantLock[concurrencyLevel];

        int baseCap = totalCapacity / concurrencyLevel;
        int remainder = totalCapacity % concurrencyLevel;
        for (int i = 0; i < concurrencyLevel; i++) {
            int cap = baseCap + (i < remainder ? 1 : 0);
            shards[i] = new LFUCache<>(Math.max(1, cap));
            shardLocks[i] = new ReentrantLock();
        }
    }

    private int shardIndex(K key) {
        Objects.requireNonNull(key, "Key cannot be null");
        int h = key.hashCode();
        int spread = (h ^ (h >>> 16)) & 0x7fffffff;
        return spread % shards.length;
    }

    private LFUCache<K, V> shardFor(K key) {
        return shards[shardIndex(key)];
    }

    @Override
    public V get(K key) {
        int index = shardIndex(key);
        ReentrantLock lock = shardLocks[index];
        lock.lock();
        try {
            return shards[index].get(key);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void put(K key, V value, long ttlMillis) {
        int index = shardIndex(key);
        ReentrantLock lock = shardLocks[index];
        lock.lock();
        try {
            long effectiveTtl = ttlMillis > 0 ? ttlMillis : defaultTtlMillis;
            shards[index].put(key, value, effectiveTtl);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void remove(K key) {
        int index = shardIndex(key);
        ReentrantLock lock = shardLocks[index];
        lock.lock();
        try {
            shards[index].remove(key);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public int size() {
        int total = 0;
        for (int i = 0; i < shards.length; i++) {
            shardLocks[i].lock();
            try {
                total += shards[i].size();
            } finally {
                shardLocks[i].unlock();
            }
        }
        return total;
    }

    @Override
    public String policyName() {
        return Policy.STRIPED_LFU.name();
    }
}

