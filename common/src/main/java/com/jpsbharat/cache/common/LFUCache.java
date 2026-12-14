package com.jpsbharat.cache.common;

import com.jpsbharat.cache.common.model.CacheEngine;
import com.jpsbharat.cache.common.model.CacheEntry;
import com.jpsbharat.cache.common.model.Policy;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;

public class LFUCache<K, V> implements CacheEngine<K, V> {
    private final int capacity;
    private int minFreq;
    private final Map<K, CacheEntry<V>> keyMap = new HashMap<>();
    private final Map<Integer, LinkedHashSet<K>> freqMap = new HashMap<>();

    public LFUCache(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("Capacity must be > 0");
        }
        this.capacity = capacity;
    }

    @Override
    public V get(K key) {
        CacheEntry<V> entry = keyMap.get(key);
        if (entry == null) {
            return null;
        }
        if (entry.isExpired()) {
            removeInternal(key, entry);
            return null;
        }
        updateFrequency(key, entry);
        return entry.getValue();
    }

    @Override
    public void put(K key, V value, long ttlMillis) {
        CacheEntry<V> existing = keyMap.get(key);
        if (existing != null) {
            existing.setValue(value);
            existing.setExpiryTime(ttlMillis > 0
                    ? System.currentTimeMillis() + ttlMillis
                    : Long.MAX_VALUE);
            updateFrequency(key, existing);
            return;
        }

        if (keyMap.size() >= capacity) {
            evict();
        }

        keyMap.put(key, new CacheEntry<>(value, ttlMillis));
        minFreq = 1;
        freqMap.computeIfAbsent(1, ignored -> new LinkedHashSet<>()).add(key);
    }

    @Override
    public void remove(K key) {
        CacheEntry<V> entry = keyMap.get(key);
        if (entry != null) {
            removeInternal(key, entry);
        }
    }

    @Override
    public int size() {
        return keyMap.size();
    }

    @Override
    public String policyName() {
        return Policy.STRIPED_LFU.name();
    }

    private void updateFrequency(K key, CacheEntry<V> entry) {
        int oldFreq = entry.getFrequency();
        LinkedHashSet<K> oldBucket = freqMap.get(oldFreq);
        if (oldBucket != null) {
            oldBucket.remove(key);
        }

        if (oldFreq == minFreq && (oldBucket == null || oldBucket.isEmpty())) {
            minFreq++;
        }

        int newFreq = oldFreq + 1;
        entry.setFrequency(newFreq);
        freqMap.computeIfAbsent(newFreq, ignored -> new LinkedHashSet<>()).add(key);
    }

    private void evict() {
        for (Map.Entry<K, CacheEntry<V>> entry : keyMap.entrySet()) {
            if (entry.getValue().isExpired()) {
                removeInternal(entry.getKey(), entry.getValue());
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
        LinkedHashSet<K> bucket = freqMap.get(entry.getFrequency());
        if (bucket != null) {
            bucket.remove(key);
        }
    }
}
