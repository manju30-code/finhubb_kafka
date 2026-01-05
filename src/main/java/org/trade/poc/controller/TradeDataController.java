package org.trade.poc.controller;

import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.trade.poc.security.RateLimiter;

import java.time.LocalDate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

@RestController
@RequestMapping("/api/v1")
public class TradeDataController {

    private static final Logger log = LoggerFactory.getLogger(TradeDataController.class);

    private final StringRedisTemplate redisTemplate;
    private final RateLimiter rateLimiter;

    public TradeDataController(StringRedisTemplate redisTemplate, RateLimiter rateLimiter) {
        this.redisTemplate = redisTemplate;
        this.rateLimiter = rateLimiter;
    }

    /**
     * API 1: Real-time Analytics endpoint, reading aggregated stats from Redis.
     * http://localhost:8080/api/v1/analytics?date=2025-12-15&symbol=BINANCE:BTCUSDT
     */
    @GetMapping("/analytics")
    public Map<String, Object> getStats(
            @RequestParam(required = false) String date,
            @RequestParam String symbol, HttpServletRequest request) {

        String clientIp = request.getRemoteAddr();
        if (!rateLimiter.isAllowed(clientIp)) {
            log.error("Rate limit exceeded for IP: {}, symbol: {}", clientIp, symbol);
            return Map.of(
                    "error", "429 Too Many Requests",
                    "message", "Rate limit exceeded: 5 calls per 5 minutes allowed.",
                    "status", HttpStatus.TOO_MANY_REQUESTS.value()
            );
        }


        String targetDate = (date != null) ? date : LocalDate.now().toString();
        String prefix = "stats:" + targetDate + ":" + symbol + ":";

        // Fetch all three keys in one go for efficiency
        List<String> keys = List.of(
                prefix.concat("count"),
                prefix.concat("qty"),
                prefix.concat("value")
        );

        List<String> results = redisTemplate.opsForValue().multiGet(keys);

        String count = (results != null && results.get(0) != null) ? results.get(0) : "0";
        String qty = (results != null && results.get(1) != null) ? results.get(1) : "0";
        String val = (results != null && results.get(2) != null) ? results.get(2) : "0.0";

        // Calculate Volume-Weighted Average Price (VWAP) as an extra analytical metric
        double vwap = 0.0;
        double totalQty = Double.parseDouble(qty);
        if (totalQty > 0) {
            vwap = Double.parseDouble(val) / totalQty;
        }

        Map<String, Object> response = new HashMap<>();
        response.put("date", targetDate);
        response.put("symbol", symbol);
        response.put("total_transactions", Long.parseLong(count));
        response.put("total_quantity", totalQty);
        response.put("total_market_value", Double.parseDouble(val));
        response.put("vwap", vwap); // Value-Added Metric
        response.put("data_latency", "Real-time (Redis Cache)");

        log.info("Trade data fetched successfully for symbol: {}, date: {}", symbol, targetDate);

        return response;
    }

    /**
     * API 2: Reference Data Lookup, ensuring fast access to static data.
     * http://localhost:8080/api/v1/refdata/BINANCE:BTCUSDT
     */
    @GetMapping("/refdata/{symbol}")
    public Map<String, Object> getReferenceData(@PathVariable String symbol) {
        Set<String> keys = redisTemplate.keys("ref:symbol:" + symbol + ":*");

        if (keys == null || keys.isEmpty()) {
            return Map.of("symbol", symbol, "status", "Reference data not found");
        }

        Map<String, Object> refData = new HashMap<>();
        for (String key : keys) {
            // Extracts "exchange" or "tickSize" from the full key name
            String field = key.substring(key.lastIndexOf(':') + 1);
            refData.put(field, redisTemplate.opsForValue().get(key));
        }

        refData.put("tickSize", redisTemplate.opsForValue().get("ref:symbol:" + symbol + ":tickSize"));
        refData.put("symbol", symbol);
        refData.put("source", "Redis Cache");
        log.info("Reference data fetched successfully for symbol: {}", symbol);
        return refData;

    }
}
