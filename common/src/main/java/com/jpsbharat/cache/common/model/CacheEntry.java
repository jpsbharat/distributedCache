package com.jpsbharat.cache.common.model;

public class CacheEntry<V> {
    private V value;
    private int freq = 1;
    private long expiryTime;

    public CacheEntry(V value, long expiryTime) {
        this.value = value;
        this.expiryTime = expiryTime > 0
                ? System.currentTimeMillis() + expiryTime
                : Long.MAX_VALUE;
    }

    public boolean isExpired() {
        return System.currentTimeMillis() > expiryTime;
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

    public long getExpiryTime() {
        return expiryTime;
    }

    public void setExpiryTime(long expiryTime) {
        this.expiryTime = expiryTime;
    }
}
