package org.trade.poc.services;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.web.client.RestOperations;
import org.springframework.web.client.RestTemplate;
import org.trade.poc.FinnHubTrade;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class ReconcileTrade {

    final String FINNHUB_API_KEY = "d4vdm2hr01qs25evdetgd4vdm2hr01qs25evdeu0";
    RestOperations restTemplate = new RestTemplate();;
    final Double VARIANCE_THRESHOLD = Double.valueOf("0.05");


    public Map<String, Double> calculateDailyVolumes(String filePath) throws IOException {
        Map<String, Double> volumes = new HashMap<>();
        ObjectMapper mapper = new ObjectMapper();

        // Streaming through the file for memory efficiency with large data
        try (BufferedReader reader = new BufferedReader(new FileReader(filePath))) {
            String line;
            while ((line = reader.readLine()) != null) {
                FinnHubTrade.TradeData trade = mapper.readValue(line, FinnHubTrade.TradeData.class);
                volumes.merge(trade.getSymbol(), trade.getVolume(), Double::sum);
            }
        }
        return volumes;
    }

    public void reconcile(String symbol, double localVolume, long unixTimestamp, String mockFilePath) throws IOException {
        String candleUrl = String.format(
                "https://finnhub.io/api/v1/stock/candle?symbol=%s&resolution=D&from=%d&to=%d&token=%s",
                symbol, unixTimestamp, unixTimestamp, FINNHUB_API_KEY);
        

        //Below line is commented as this call is available only for premium users.
        //Map response = restTemplate.getForObject(candleUrl, Map.class);
        Map<String, Object> response = getMockDate(mockFilePath);
        List<? extends Number> officialVolumes = (List<? extends Number>) response.get("v");

        if (officialVolumes != null && !officialVolumes.isEmpty()) {
            double marketVolume = officialVolumes.get(0).doubleValue();
            double variance = Math.abs(localVolume - marketVolume)/marketVolume;

            System.out.println("officialVolumes: " + officialVolumes);
            System.out.println("localVolume: " + localVolume);
            System.out.println("Calculated variance " + variance);

            if (variance > VARIANCE_THRESHOLD) {
                System.err.println("Reconcillation failed for "+symbol+". Possible drop of data from FinnHub");
            }else{
                System.out.println("Reconcillation successful for "+symbol+". Variance within threshold");
            }
        }
    }

    private Map<String, Object>  getMockDate(String filePath) throws IOException{
        ObjectMapper mapper = new ObjectMapper();

        return mapper.readValue(new File(filePath),
                new TypeReference<Map<String, Object>>() {});
    }


    public static void main (String[] args){
        ReconcileTrade reconcileTrade = new ReconcileTrade();
        String aapl_file = "C:\\Users\\manju\\IdeaProjects\\TradeProcessor\\AAPL_stock_daily.json";
        String googl_file = "C:\\Users\\manju\\IdeaProjects\\TradeProcessor\\GOOGL_stock_daily.json";
        String filePath = "C:\\Users\\manju\\IdeaProjects\\TradeProcessor\\20251217_trade.jsonl";
        try {
            Map<String, Double> volumes = reconcileTrade.calculateDailyVolumes(filePath);
            System.out.println("Daily volumes calculated: " + volumes);
            System.out.println("***Apple Recon:");
            reconcileTrade.reconcile("AAPL", volumes.getOrDefault("AAPL", 0.0), System.currentTimeMillis(),aapl_file);
            System.out.println("****Google Recon:");
            reconcileTrade.reconcile("GOOGL", volumes.getOrDefault("GOOGL", 0.0), System.currentTimeMillis(),googl_file);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

}
