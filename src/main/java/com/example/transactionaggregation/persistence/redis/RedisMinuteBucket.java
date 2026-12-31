package com.example.transactionaggregation.persistence.redis;

import java.time.Duration;
import java.time.Instant;
import java.util.Locale;

final class RedisMinuteBucket {
    static final Duration WINDOW = Duration.ofHours(24);

    private RedisMinuteBucket() {}

    static String summaryKey(RedisAggregateNamespace namespace, Instant minute) {
        return namespace.keyPrefix() + "minute:" + epochMinute(minute.getEpochSecond());
    }

    static String prefixKey(RedisAggregateNamespace namespace, Instant minute) {
        return summaryKey(namespace, minute) + ":prefix";
    }

    static String markerKey(RedisAggregateNamespace namespace, String eventId) {
        return namespace.keyPrefix() + "event:" + eventId;
    }

    static long epochMinute(long epochSecond) {
        return Math.floorDiv(epochSecond, 60);
    }

    static String offset(Instant minute, Instant timestamp) {
        return String.format(Locale.ROOT, "%011d", Duration.between(minute, timestamp).toNanos());
    }

    static String encodeTimestamp(Instant timestamp) {
        long shiftedSeconds = timestamp.getEpochSecond() - Instant.MIN.getEpochSecond();
        return String.format(Locale.ROOT, "%017d%09d", shiftedSeconds, timestamp.getNano());
    }

    static Instant decodeTimestamp(String timestamp) {
        long seconds = Long.parseLong(timestamp.substring(0, 17)) + Instant.MIN.getEpochSecond();
        return Instant.ofEpochSecond(seconds, Long.parseLong(timestamp.substring(17)));
    }
}
