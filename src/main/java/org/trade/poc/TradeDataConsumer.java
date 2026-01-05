package org.trade.poc;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


@Service
public class TradeDataConsumer {
    private static final Logger log = LoggerFactory.getLogger(TradeDataConsumer.class);
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper mapper = new ObjectMapper();
    private final KafkaTemplate<String, String> kafkaTemplate;

    private static final DateTimeFormatter DATE_FORMAT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneId.systemDefault());
    private static final DateTimeFormatter DATE_FORMAT2 =
            DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneId.systemDefault());


    public TradeDataConsumer(StringRedisTemplate redisTemplate, KafkaTemplate<String, String> kafkaTemplate) {
        this.redisTemplate = redisTemplate;

        // 1. Load Bitcoin Ref Data
        redisTemplate.opsForValue().setIfAbsent("ref:symbol:BINANCE:BTCUSDT:tickSize", "0.01");
        redisTemplate.opsForValue().setIfAbsent("ref:symbol:BINANCE:BTCUSDT:exchange", "BINANCE");

        // 2. Load Forex Ref Data
        redisTemplate.opsForValue().setIfAbsent("ref:symbol:OANDA:EUR_USD:tickSize", "0.00001");
        redisTemplate.opsForValue().setIfAbsent("ref:symbol:OANDA:EUR_USD:exchange", "OANDA");

        System.out.println("Reference Data Cache Loaded");
        this.kafkaTemplate = kafkaTemplate;
    }
    // CONSUMER GROUP 1: Real-time Analytics
    @KafkaListener(topics = "market-trades", groupId = "cg-realtime-analytics",
            concurrency = "5",containerFactory="rtContainerFactory")
    public void processRealTime(String message) throws Exception {

        if (message == null || message.isBlank()) {
            return;
        }


        final FinnHubTrade.TradeData trade;
        try {
            //to simulate DLQ.
            //message = "{\"s\":\"BINANCE:BTCUSDT\",\"p\":87252.44,\"t\":1765987261893,\"v\":6.0E-5\"c\":null}";
            trade = mapper.readValue(message, FinnHubTrade.TradeData.class);
        } catch (JsonProcessingException e) {
            // Drop malformed/unexpected JSON so one bad record doesn't poison the partition.
            log.error("[cg-realtime-analytics] JSON parse failed: {}", e.getMessage());
            System.err.println("[cg-realtime-analytics] Payload: " + message);
            publishToDLQ(message, e.getMessage());
            return;
        }

        if (trade == null) {
            return;
        }

        String dateKey = DATE_FORMAT.format(Instant.ofEpochMilli(trade.getTimestamp()));
        String prefix = "stats:" + dateKey + ":" + trade.getSymbol();

        redisTemplate.opsForValue().increment(prefix + ":count");
        redisTemplate.opsForValue().increment(prefix + ":qty", trade.getVolume());
        redisTemplate.opsForValue().increment(prefix + ":value", trade.getPrice() * trade.getVolume());

        log.debug("Trade processed successfully for symbol: {}, volume: {}, price: {}", trade.getSymbol(), trade.getVolume(), trade.getPrice());

    }

    private void publishToDLQ(String message, String errorMessage) {
        Map<String, Object> errorPayload = new HashMap<>();
        errorPayload.put("raw_payload", message);
        errorPayload.put("error_message", errorMessage);
        errorPayload.put("failed_at", System.currentTimeMillis());

        log.info("Publishing trade processing error to DLQ");
        try {
            // Convert Map to proper JSON string
            String jsonPayload = mapper.writeValueAsString(errorPayload);

            // Send to DLQ topic
            kafkaTemplate.send("market-trades-dlq", jsonPayload)
                    .whenComplete((result, ex) -> {
                        if (ex == null) {
                            System.out.println("Successfully sent to DLQ: " + jsonPayload);
                        } else {
                            System.err.println("Failed to send to DLQ: " + ex.getMessage());
                        }
                    });
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize DLQ payload: " + e.getMessage());
            System.err.println("Failed to serialize DLQ payload: " + e.getMessage());
        }
    }

    // CONSUMER GROUP 2: Batch Process
    @KafkaListener(topics = "market-trades", groupId = "cg-eod-batch-recon"
            ,containerFactory="batchContainerFactory")
    public void processBatch(List<String> messages) throws Exception {
        long timeStamp = mapper.readValue(messages.get(0), FinnHubTrade.TradeData.class).getTimestamp();
        String tradeDate = DATE_FORMAT2.format(Instant.ofEpochMilli(timeStamp));
        try (PrintWriter writer = new PrintWriter(new FileWriter(tradeDate+"_trade.jsonl", true))) {
            for (String msg : messages) {
                writer.println(msg);
            }
            System.out.println("[Batch] Persisted batch of " + messages.size() + " trades.");

        } catch (IOException e) {
            log.error("Error processing batch consumer" + e.getMessage());
            throw new RuntimeException("Disk write failed");
        }
    }

}
