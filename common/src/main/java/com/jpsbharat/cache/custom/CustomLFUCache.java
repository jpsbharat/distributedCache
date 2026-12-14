package com.jpsbharat.cache.custom;

import com.jpsbharat.cache.model.CacheEngine;

public class CustomLFUCache<K, V> implements CacheEngine<K, V> {
    @Override
    public V get(K key) {
        return null;
    }

    @Override
    public void put(K key, V value, long ttlMillis) {

    }

    @Override
    public void remove(K key) {

    }

    @Override
    public int size() {
        return 0;
    }

    @Override
    public String policyName() {
        return "CustomLFUCache";
    }
}
