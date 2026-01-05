package org.trade.poc;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.kafka.core.KafkaTemplate;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class TradeDataConsumerTest {
    @Mock private StringRedisTemplate redisTemplate;
    @Mock private KafkaTemplate<String, String> kafkaTemplate;
    @Mock private ValueOperations<String, String> valueOps;
    @InjectMocks private TradeDataConsumer consumer;

    @BeforeEach
    void setUp() {
        // Mock the opsForValue() call used in the constructor
        when(redisTemplate.opsForValue()).thenReturn(valueOps);

        // Manually instantiate to ensure constructor logic (Redis sets) executes with mocked dependencies
        consumer = new TradeDataConsumer(redisTemplate, kafkaTemplate);
    }

    @Test
    void shouldRouteToDLQ_WhenJsonIsMalformed() {
        String badJson = "{\"s\":\"BINANCE:BTCUSDT\",\"p\":87252.44,\"t\":1765987261893,\"v\":6.0E-5\"c\":null}";

        try {
            consumer.processRealTime(badJson);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        // Verify kafkaTemplate.send was called for the DLQ topic
        // (Assuming you injected KafkaTemplate in the consumer)
        verify(kafkaTemplate, times(1)).send(eq("market-trades-dlq"), anyString());
    }
}