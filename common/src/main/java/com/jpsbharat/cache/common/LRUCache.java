package com.jpsbharat.cache.common;

import com.jpsbharat.cache.common.model.CacheEngine;
import com.jpsbharat.cache.common.model.CacheEntry;
import com.jpsbharat.cache.common.model.Policy;

import java.util.LinkedHashMap;
import java.util.Map;

public class LRUCache<K, V> implements CacheEngine<K, V> {
    private final int capacity;
    private final LinkedHashMap<K, CacheEntry<V>> map;

    public LRUCache(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("Capacity must be > 0");
        }
        this.capacity = capacity;
        this.map = new LinkedHashMap<>(capacity, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<K, CacheEntry<V>> eldest) {
                return size() > LRUCache.this.capacity;
            }
        };
    }

    @Override
    public V get(K key) {
        CacheEntry<V> entry = map.get(key);
        if (entry == null) {
            return null;
        }
        if (entry.isExpired()) {
            map.remove(key);
            return null;
        }
        return entry.getValue();
    }

    @Override
    public void put(K key, V value, long ttlMillis) {
        map.put(key, new CacheEntry<>(value, ttlMillis));
    }

    @Override
    public void remove(K key) {
        map.remove(key);
    }

    @Override
    public int size() {
        return map.size();
    }

    @Override
    public String policyName() {
        return Policy.STRIPED_LRU.name();
    }
}
