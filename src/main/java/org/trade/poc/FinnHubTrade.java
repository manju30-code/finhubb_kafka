package org.trade.poc;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;
import java.util.List;

@Data
public class FinnHubTrade {

    // Finnhub sends a structure: {"data": [ ... trades ... ], "type": "trade"}

    @JsonProperty("type")
    private String type;

    @JsonProperty("data")
    private List<TradeData> data;


    @Data
    public static class TradeData {
        @JsonProperty("s") // Symbol
        private String symbol;

        @JsonProperty("p") // Price
        private double price;

        @JsonProperty("t") // Unix millisecond timestamp
        private long timestamp;

        @JsonProperty("v") // Volume
        private double volume;

        @JsonProperty("c") // Trade Conditions
        private List<String> conditions; // It's a list of condition codes
    }
}
