package org.trade.poc.security;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

@Service
public class RateLimiter {

    private static final Logger log = LoggerFactory.getLogger(RateLimiter.class);

    private final StringRedisTemplate redisTemplate;
    private final int MAX_REQUESTS = 5;
    private final int WINDOW_MINUTES = 5;


    public RateLimiter(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }
    public boolean isAllowed(String requestId) {
        log.debug("Checking rate limit for request ID: {}", requestId);

        String key = "ratelimit_api_analytics:" + requestId;
        long now = Instant.now().getEpochSecond();
        long windowStart = now - (WINDOW_MINUTES * 60);

        //optforZSet is to manage add, remove key value efficiently.
        redisTemplate.opsForZSet().removeRangeByScore(key, 0, windowStart);

        Long currentRequestCount = redisTemplate.opsForZSet().zCard(key);

        if (currentRequestCount != null && currentRequestCount >= MAX_REQUESTS) {
            return false; // Limit exceeded
        }
        redisTemplate.opsForZSet().add(key, String.valueOf(now), now);
        redisTemplate.expire(key, WINDOW_MINUTES, TimeUnit.MINUTES);

        return true;
    }

}
