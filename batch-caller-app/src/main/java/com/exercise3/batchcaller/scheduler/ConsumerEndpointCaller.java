package com.exercise3.batchcaller.scheduler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;

import java.util.Map;

@Component
public class ConsumerEndpointCaller {

    private static final Logger log = LoggerFactory.getLogger(ConsumerEndpointCaller.class);

    private final RestTemplate restTemplate = new RestTemplate();

    private final String consumeUrl;
    private final int defaultMax;

    public ConsumerEndpointCaller(
            @Value("${consumer.service.url:http://kafka-batch-app:8083/api/v1/events}") String consumeUrl,
            @Value("${consumer.service.max:10}") int defaultMax) {
        this.consumeUrl = consumeUrl;
        this.defaultMax = defaultMax;
    }

    @Scheduled(cron = "${consumer.schedule.cron:0 */5 * * * *}")
    public void callEndpoint() {
        String url = consumeUrl + "?max=" + defaultMax;
        try {
            ResponseEntity<Map> response = restTemplate.getForEntity(url, Map.class);
            if (response.getStatusCode().is2xxSuccessful() && response.getBody() != null) {
                log.info("Called consumer: events={}, remaining={}, hasMore={}",
                        response.getBody().get("events"),
                        response.getBody().get("remainingCount"),
                        response.getBody().get("hasMore"));
            } else {
                log.warn("Non-2xx from consumer: {}", response.getStatusCode());
            }
        } catch (RestClientException e) {
            log.error("Failed calling {}: {}", url, e.getMessage());
        }
    }
}


