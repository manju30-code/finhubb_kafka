package org.trade.poc;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@SpringBootApplication
public class TradeProcessorApplication {
    private static final Logger log = LoggerFactory.getLogger(TradeProcessorApplication.class);
    public static void main(String[] args) {
        log.info("Starting Trade Processor Application");
        SpringApplication.run(TradeProcessorApplication.class, args);
    }
}