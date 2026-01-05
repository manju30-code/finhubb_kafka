package org.trade.poc.security;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class RateLimiterTest {
    private StringRedisTemplate redisTemplate;
    private ZSetOperations<String, String> zSetOperations;
    private RateLimiter rateLimiter;

    @BeforeEach
    void setUp() {
        redisTemplate = mock(StringRedisTemplate.class);
        zSetOperations = mock(ZSetOperations.class);
        when(redisTemplate.opsForZSet()).thenReturn(zSetOperations);
        rateLimiter = new RateLimiter(redisTemplate);
    }

    @Test
    void shouldAllowRequest_WhenUnderLimit() {
        when(zSetOperations.zCard(anyString())).thenReturn(3L); // 3 requests made
        boolean result = rateLimiter.isAllowed("127.0.0.1");
        assertTrue(result, "Should allow request when count is 3");
    }

    @Test
    void shouldBlockRequest_WhenOverLimit() {
        when(zSetOperations.zCard(anyString())).thenReturn(5L); // 5 requests made
        boolean result = rateLimiter.isAllowed("127.0.0.1");
        assertFalse(result, "Should return false when count reaches MAX_REQUESTS (5)");
    }
}