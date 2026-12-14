package com.jpsbharat.cache.nio;

import java.nio.ByteBuffer;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

public class ConnectionContext {
    private ByteBuffer payloadBuf = null;
    private final ByteBuffer lengthBuf = ByteBuffer.allocate(4);
    private final Queue<ByteBuffer> writeQueue = new ConcurrentLinkedQueue<>();

    public ByteBuffer getPayloadBuf() {
        return payloadBuf;
    }

    public void setPayloadBuf(ByteBuffer payloadBuf) {
        this.payloadBuf = payloadBuf;
    }

    public ByteBuffer getLengthBuf() {
        return lengthBuf;
    }

    public Queue<ByteBuffer> getWriteQueue() {
        return writeQueue;
    }
}
