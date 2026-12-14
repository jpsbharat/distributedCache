package com.jpsbharat.cache.custom;

public class Entry<K, V> {
    private K key;
    private V value;
    private int freq = 1;
    private long ttl;
    private Entry<K, V> prev;
    private Entry<K, V> next;

    public Entry(K key, V value, long ttl) {
        this.key = key;
        this.value = value;
        this.ttl = ttl > 0
                ? System.currentTimeMillis() + ttl
                : Long.MAX_VALUE;
    }

    public boolean isExpired() {
        return System.currentTimeMillis() > ttl;
    }

    public K getKey() {
        return key;
    }

    public void setKey(K key) {
        this.key = key;
    }

    public V getValue() {
        return value;
    }

    public void setValue(V value) {
        this.value = value;
    }

    public int getFrequency() {
        return freq;
    }

    public void setFrequency(int freq) {
        this.freq = freq;
    }

    public long getTtl() {
        return ttl;
    }

    public void setTtl(long ttl) {
        this.ttl = ttl;
    }

    public Entry<K, V> getPrev() {
        return prev;
    }

    public void setPrev(Entry<K, V> prev) {
        this.prev = prev;
    }

    public Entry<K, V> getNext() {
        return next;
    }

    public void setNext(Entry<K, V> next) {
        this.next = next;
    }
}
