package com.thread.loop.engine.recommend.reader;

import java.time.Clock;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Set;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations.TypedTuple;
import org.springframework.stereotype.Component;

import com.thread.loop.engine.recommend.dto.TrendingItem;

@Component
public class TrendingReader {

    public static final String KEY_PREFIX = "trending:view:";
    private static final int MAX_ADVANCE_ATTEMPTS = 3;
    
    @Value("${app.trending.window-minutes}")
    private long windowMinutes;

    @Value("${app.trending.advance-minutes}") 
    private long advanceMinutes;

    private final StringRedisTemplate redisTemplate;
    private final Clock clock;

    public TrendingReader(StringRedisTemplate redisTemplate, Clock clock) {
        this.redisTemplate = redisTemplate;
        this.clock = clock;
    }

    public List<TrendingItem> readTrending(int limit) {
        if (limit <= 0) {
            return Collections.emptyList();
        }
        long nowMillis = clock.millis();
        long windowSizeMillis = Duration.ofMinutes(windowMinutes).toMillis();
        long advanceMillis = Duration.ofMinutes(advanceMinutes).toMillis();
        long candidateStart = computeWindowStart(nowMillis, windowSizeMillis, advanceMillis);

        for (int attempt = 0; attempt < MAX_ADVANCE_ATTEMPTS; attempt++) {
            String key = KEY_PREFIX + candidateStart;
            Set<TypedTuple<String>> entries = redisTemplate.opsForZSet()
                    .reverseRangeWithScores(key, 0, limit - 1);
            
            if (entries != null && !entries.isEmpty()) {
                return entries.stream()
                        .filter(entry -> entry.getValue() != null && entry.getScore() != null)
                        .map(entry -> new TrendingItem(entry.getValue(), entry.getScore().longValue()))
                        .toList();
            }
            candidateStart += advanceMillis;
        }
        return Collections.emptyList();
    }

    private long computeWindowStart(long nowMillis, long sizeMillis, long advanceMillis) {
        long bucketIndex = Math.floorDiv(nowMillis - sizeMillis, advanceMillis);
        return bucketIndex * advanceMillis + advanceMillis;
    }
}
