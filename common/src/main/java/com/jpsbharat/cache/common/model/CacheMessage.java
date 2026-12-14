package com.jpsbharat.cache.common.model;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public record CacheMessage(
        String requestId,
        String op,
        String key,
        String value,
        long ttlMillis,
        List<String> peers,
        String error
) {

    public String toJson() {
        StringBuilder sb = new StringBuilder("{");
        appendField(sb, "requestId", requestId, true);
        appendField(sb, "op", op, false);
        if (key != null) {
            appendField(sb, "key", key, false);
        }
        if (value != null) {
            appendField(sb, "value", value, false);
        }
        if (ttlMillis > 0) {
            sb.append(",\"ttlMillis\":").append(ttlMillis);
        }
        if (peers != null && !peers.isEmpty()) {
            sb.append(",\"peers\":[");
            for (int i = 0; i < peers.size(); i++) {
                if (i > 0) {
                    sb.append(",");
                }
                sb.append("\"").append(escape(peers.get(i))).append("\"");
            }
            sb.append("]");
        }
        if (error != null) {
            appendField(sb, "error", error, false);
        }
        sb.append("}");
        return sb.toString();
    }

    public ByteBuffer toFramedBuffer() {
        byte[] payload = toJson().getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(4 + payload.length);
        buf.putInt(payload.length);
        buf.put(payload);
        buf.flip();
        return buf;
    }

    public static CacheMessage fromJson(String json) {
        String reqId = extractString(json, "requestId");
        String op = extractString(json, "op");
        String key = extractString(json, "key");
        String val = extractString(json, "value");
        long ttl = extractLong(json, "ttlMillis");
        List<String> peers = extractStringArray(json, "peers");
        String err = extractString(json, "error");
        return new CacheMessage(reqId, op, key, val, ttl, peers, err);
    }

    private static void appendField(StringBuilder sb, String k, String v, boolean first) {
        if (!first) {
            sb.append(",");
        }
        sb.append("\"").append(k).append("\":\"").append(escape(v)).append("\"");
    }

    private static String escape(String s) {
        if (s == null) {
            return "";
        }
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static String extractString(String json, String field) {
        Pattern pattern = Pattern.compile("\"" + field + "\"\\s*:\\s*\"((?:[^\"\\\\]|\\\\.)*)\"");
        Matcher matcher = pattern.matcher(json);
        if (matcher.find()) {
            return matcher.group(1).replace("\\\"", "\"").replace("\\\\", "\\");
        }
        return null;
    }

    private static long extractLong(String json, String field) {
        Pattern pattern = Pattern.compile("\"" + field + "\"\\s*:\\s*(\\d+)");
        Matcher matcher = pattern.matcher(json);
        if (matcher.find()) {
            return Long.parseLong(matcher.group(1));
        }
        return 0L;
    }

    private static List<String> extractStringArray(String json, String field) {
        Pattern pattern = Pattern.compile("\"" + field + "\"\\s*:\\s*\\[(.*?)\\]");
        Matcher matcher = pattern.matcher(json);
        if (!matcher.find()) {
            return List.of();
        }
        List<String> list = new ArrayList<>();
        Matcher itemMatcher = Pattern.compile("\"([^\"]+)\"").matcher(matcher.group(1));
        while (itemMatcher.find()) {
            list.add(itemMatcher.group(1));
        }
        return list;
    }
}

