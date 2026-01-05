package org.trade.poc;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.trade.poc.config.TradeDataProducerConfig;

import java.net.URI;

public class FinnHubClient extends WebSocketClient {
    private KafkaProducer<String, String> kafkaProducer = null;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private static final String KAFKA_TOPIC = "market-trades";


    public FinnHubClient(URI serverUri) {
        super(serverUri);
        kafkaProducer = new TradeDataProducerConfig().getKafkaProducer();
    }

    private void subscribe(String symbol) {
        String subMessage = String.format("{\"type\":\"subscribe\",\"symbol\":\"%s\"}", symbol);
        send(subMessage);
        System.out.println("-> Subscribed to " + symbol);
    }

    @Override
    public void onOpen(ServerHandshake serverHandshake) {
        System.out.println("Connected to FinnHub WebSocket server");
        subscribe("BINANCE:BTCUSDT");
        subscribe("OANDA:EUR_USD");
        subscribe("OANDA:TRY_JPY");
        subscribe("AAPL");
        subscribe("GOOGL");
    }

    @Override
    public void onMessage(String s) {
        try {
            // Parse the incoming JSON message. Can add adaptive marshalling.
            FinnHubTrade tradeData = objectMapper.readValue(s, FinnHubTrade.class);

            if (tradeData.getData() == null || tradeData.getData().isEmpty()) {
                return;
            }

            for (FinnHubTrade.TradeData trade : tradeData.getData()) {
                // Serialize the inner trade object back to JSON for Kafka
                String tradeJson = objectMapper.writeValueAsString(trade);

                // Create Kafka Record (Use Symbol as key for ordering and partition assignment)
                ProducerRecord<String, String> record = new ProducerRecord<>(
                        KAFKA_TOPIC,
                        trade.getSymbol(),
                        tradeJson
                );


                kafkaProducer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("Kafka send failed: " + exception.getMessage());
                    }
                });
            }

        } catch (Exception e) {
            System.err.println("Error processing message or sending to Kafka: " + e.getMessage());
        }
    }

    @Override
    public void onClose(int code, String reason, boolean remote) {
        System.out.println("WebSocket connection closed - " + reason);
        try {
            kafkaProducer.flush();
        } finally {
            kafkaProducer.close();
        }
    }

    @Override
    public void onError(Exception e) {
        System.err.println("Error in WebSocket communication: " + e.getMessage());
    }

    public static void main (String[] args) throws Exception{
        final String FINNHUB_API_KEY = "d4vdm2hr01qs25evdetgd4vdm2hr01qs25evdeu0";

        URI finnhubUri = new URI("wss://ws.finnhub.io/?token=" + FINNHUB_API_KEY);

        FinnHubClient client = new FinnHubClient(finnhubUri);
        //client.connect();

        client.connectBlocking();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down WebSocket client...");
            try {
                client.close();
            } catch (Exception ignored) {
                // best-effort shutdown
            }
        }));

    }
}
