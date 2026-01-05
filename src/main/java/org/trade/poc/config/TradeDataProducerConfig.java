package org.trade.poc.config;

import org.apache.kafka.clients.producer.KafkaProducer;

import java.util.Properties;

public class TradeDataProducerConfig {

    public KafkaProducer<String, String>  getKafkaProducer() {
        Properties props = new Properties();
        props.put("bootstrap.servers", "172.21.246.18:9092"); // WSL2 Kafka Broker
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("acks", "1"); // Trade-off: Lower latency, but high reliability is not 3 (all)

        return new KafkaProducer<>(props);
    }
}
