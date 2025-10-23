package com.exercise3.batchapp.controller;

import com.exercise3.audit.annotation.Auditable;
import com.exercise3.batchapp.dto.BatchConsumeResponse;
import com.exercise3.batchapp.service.ManualBatchConsumerService;
import com.exercise3.batchapp.service.ProducerService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@Validated
@RestController
@RequestMapping("/api/v1/events")
public class EventController
{

    private final ManualBatchConsumerService consumerService;
    private final int defaultMax;

    @Autowired
    private ProducerService producerService;

    @Auditable
    @GetMapping
    public ResponseEntity<BatchConsumeResponse> consume(
            @RequestParam(value = "max", required = false) Integer max) {
        int limit = (max == null || max <= 0) ? defaultMax : max;
        return ResponseEntity.ok(consumerService.consumeBatch(limit));
    }

    public EventController(ManualBatchConsumerService consumerService,
                           @Value("${app.kafka.consume.maxPerRequest:10}") int defaultMax)
    {
        this.consumerService = consumerService;
        this.defaultMax = defaultMax;
    }

    @Auditable
    @PostMapping
    public void produce(@RequestBody String event)
    {
        producerService.publishEvent(event);
    }

    @Auditable
    @PostMapping("/batch")
    public void produce(@RequestBody List<String> events)
    {
        for (String event : events)
            producerService.publishEvent(event);
    }
}



