package com.jpsbharat.cache.custom;

import com.jpsbharat.cache.model.CacheEngine;

import java.util.Map;

public class CustomLRUCache<K, V> implements CacheEngine<K, V> {
    private final int ttl;
    private final int capacity;
    private Entry<K, V> head;
    private Entry<K, V> tail;
    private Map<K, Entry<K, V>> cache;

    public CustomLRUCache(int capacity, int ttl) {
        this.capacity = capacity;
        this.ttl = ttl;
        this.cache = new java.util.HashMap<>();
        head = new Entry<>(null, null, 0);
        tail = new Entry<>(null, null, 0);
        head.setNext(tail);
        tail.setPrev(head);
    }

    @Override
    public V get(K key) {
        Entry<K, V> entry = cache.get(key);
        if (entry == null) {
            return null;
        }

        if(entry.isExpired()) {
            removeEntry(entry);
            return null;
        }
        updateHead(entry);
        return entry.getValue();
    }

    @Override
    public void put(K key, V value, long ttlMillis) {
        Entry<K, V> entry = cache.get(key);
        if (entry == null) {
            if (cache.size() >= this.capacity) {

                // Clean up expired entries before evicting the least recently used entry
                Entry<K, V> curr = tail.getPrev();
                while (curr != head && curr.isExpired()) {
                    Entry<K, V> prev = curr.getPrev();
                    remove(curr.getKey());
                    curr = prev;
                }

                // Remove the least recently used entry
                Entry<K, V> lruEntry = tail.getPrev();
                remove(lruEntry.getKey());
            }
            entry = new Entry<>(key, value, ttlMillis);
            cache.put(key, entry);
        } else {
            entry.setValue(value);
            entry.setTtl(ttlMillis);
            updateHead(entry);
        }
    }

    @Override
    public void remove(K key) {
        Entry<K, V> entry = cache.get(key);
        if (entry != null) {
            cache.remove(key);
            removeEntry(entry);
        }
    }

    public void put(K key, V value) {
        put(key, value, ttl);
    }

    private void updateHead(Entry<K, V> entry) {
        removeEntry(entry);
        addEntry(entry);
    }

    private void removeEntry(Entry<K, V> entry) {
        entry.getPrev().setNext(entry.getNext());
        entry.getNext().setPrev(entry.getPrev());
    }

    private void addEntry(Entry<K, V> entry) {
        entry.setNext(head.getNext());
        entry.setPrev(head);
        head.getNext().setPrev(entry);
        head.setNext(entry);
    }

    @Override
    public int size() {
        return cache.size();
    }

    @Override
    public String policyName() {
        return "CustomLRUCache";
    }
}
