package com.jpsbharat.cache.common;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.ConcurrentSkipListMap;

public class ConsistentHashRing {

    private final int virtualNodes;
    private final ConcurrentSkipListMap<Long, String> ring = new ConcurrentSkipListMap<>();
    private final Set<String> liveNodes = Collections.synchronizedSet(new HashSet<>());

    public ConsistentHashRing(int virtualNodes) {
        this.virtualNodes = virtualNodes;
    }

    public void addNode(String nodeAddress) {
        if (liveNodes.add(nodeAddress)) {
            for (int i = 0; i < virtualNodes; i++) {
                ring.put(hash(nodeAddress + "#VN" + i), nodeAddress);
            }
        }
    }

    public void removeNode(String nodeAddress) {
        if (liveNodes.remove(nodeAddress)) {
            for (int i = 0; i < virtualNodes; i++) {
                ring.remove(hash(nodeAddress + "#VN" + i));
            }
        }
    }

    public String getOwnerNode(String key) {
        if (ring.isEmpty()) {
            throw new IllegalStateException("Cluster ring has no active nodes");
        }
        long h = hash(key);
        Map.Entry<Long, String> entry = ring.ceilingEntry(h);
        return (entry != null) ? entry.getValue() : ring.firstEntry().getValue();
    }

    public List<String> getAllNodes() {
        synchronized (liveNodes) {
            return new ArrayList<>(liveNodes);
        }
    }

    private long hash(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(input.getBytes(StandardCharsets.UTF_8));
            long h = 0;
            for (int i = 0; i < 8; i++) {
                h = (h << 8) | (digest[i] & 0xffL);
            }
            return h;
        } catch (Exception e) {
            return input.hashCode();
        }
    }
}

