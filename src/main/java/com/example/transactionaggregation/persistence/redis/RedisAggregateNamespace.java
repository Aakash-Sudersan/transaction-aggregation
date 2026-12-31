package com.example.transactionaggregation.persistence.redis;

import java.util.regex.Pattern;

/** Identifies one Redis aggregate generation, independently of its serving or rebuilding role. */
public record RedisAggregateNamespace(String generation) {
    private static final Pattern VALID_GENERATION = Pattern.compile("[A-Za-z0-9_-]{1,64}");
    public static final RedisAggregateNamespace LEGACY = new RedisAggregateNamespace("v1");

    public RedisAggregateNamespace {
        if (generation == null || !VALID_GENERATION.matcher(generation).matches()) {
            throw new IllegalArgumentException("Generation must contain 1-64 ASCII letters, digits, underscores or hyphens");
        }
    }

    String keyPrefix() {
        return equals(LEGACY) ? "transaction:aggregate:v1:"
                : "transaction:aggregate:v1:generation:" + generation + ":";
    }
}
